#!/usr/bin/env -S uv run --script
# /// script
# requires-python = ">=3.12"
# dependencies = [
#   # an exact version, since ZstdStore relies on bffile internals (see its docstring)
#   "bffile[zarr]==0.2.0",
#   "click",
#   # 1.8 throttles the full Python garbage collections JPype runs after Java's (jpype#1509)
#   "jpype1>=1.8.1",
#   "numcodecs",
#   "scyjava",
#   "starlette",
#   "zarr",
#   "zarr-http-server",
#   # uvicorn uses these when installed: a faster HTTP parser and event loop. They are part
#   # of its optional uvicorn[standard] dependencies; the rest of those aren't needed here
#   "httptools",
#   "uvloop; sys_platform != 'win32'",
# ]
# ///
"""Serve every image file under a directory as a read-only Zarr v3 store over HTTP,
read with Bio-Formats and re-encoded with zstd.

bffile (https://github.com/imaging-formats/bffile) wraps Bio-Formats, which reads
some 150 formats, and presents a file as an OME-Zarr (NGFF v0.5) hierarchy:
bioformats2raw layout, one multiscales group per series. This script serves that
hierarchy with zarr-http-server. Bio-Formats decodes each chunk on request. The chunk
is then compressed with zstd, zarr-python's default for Zarr v3, so most Zarr v3
clients can read it.

    uv run serve_bffile_zstd.py /path/to/images

Each option can also be set by an environment variable, BFFILE_SERVE_<OPTION>, e.g.
BFFILE_SERVE_ROOT or BFFILE_SERVE_READERS (--help lists them). Command-line flags win.

    GET /<path/to/image.czi>/zarr.json          -> root group metadata
    GET /<path/to/image.czi>/0/zarr.json        -> series 0: multiscales metadata
    GET /<path/to/image.czi>/0/0/c/0/0/0/1/2    -> one chunk of series 0, resolution 0
    GET /<path/to/image.czi>/OME/METADATA.ome.xml  -> the file's OME-XML metadata
    GET /_status                                -> settings and open images (--no-status hides it)

Each image is also served at /<path>.zarr, since some clients (napari-ome-zarr)
only recognize URLs ending in ".zarr".

Any file under the directory in a format Bio-Formats reads is served. Other files get
the same 404 as a missing file. A multi-file format (e.g. .vsi with its folder) is
served at its main file.

Chunks follow each array's native tiles (bffile's tile_size="auto"), grouped up to
512 pixels a side. Formats without native tiles get full-width bands. T, C and Z are
chunked by 1, but RGB samples, which are served as channels, share a chunk.

Each open image has up to --readers Bio-Formats readers (bffile's max_readers), opened
as needed, that read its chunks in parallel. Each reader opens the file itself, so up
to --max-open x --readers files are open at once.

uvicorn logs every request, one line per chunk. --no-access-log turns that off, e.g.
when a load balancer in front already logs requests. Other messages are still logged.

All of a file's metadata is served, including its OME-XML. Keep the server private,
like the image files themselves.
"""

import asyncio
import contextlib
import json
import logging
import pathlib
import signal
import threading
from collections import OrderedDict
from collections.abc import Iterator
from concurrent.futures import ThreadPoolExecutor
from typing import NamedTuple

import click
import numcodecs
import scyjava
from bffile import BioFile
from starlette.applications import Starlette
from starlette.middleware import Middleware
from starlette.middleware.cors import CORSMiddleware
from starlette.responses import JSONResponse, PlainTextResponse
from starlette.routing import Route
from zarr.abc.store import ByteRequest, OffsetByteRequest, RangeByteRequest, Store
from zarr.storage import WrapperStore
from zarr_http_server import serve, store_app

log = logging.getLogger("bffile-zstd")

ZARR_URL_SUFFIX = ".zarr"
# zarr-python's default is level 0, which means zstd's default, 3. On real chunks,
# level 1 was 1.3-4x faster than 3, with sizes within 2-7%
ZSTD_LEVEL = 1
ZSTD_CODEC = {"name": "zstd", "configuration": {"level": ZSTD_LEVEL, "checksum": False}}
# file names of everything in an OME-Zarr store that isn't a chunk
METADATA_DOCUMENTS = ("zarr.json", "METADATA.ome.xml")


class ImageRequest(NamedTuple):
    """A request URL, split into the image file it names and the Zarr key within it."""

    image: str   # the image file's path under the root, e.g. "a/image.czi"
    prefix: str  # the URL path that named it, e.g. "a/image.czi.zarr"
    key: str     # the Zarr key, e.g. "0/0/c/0/0/0/1/2"


class ZstdStore(WrapperStore):
    """bffile's OME-Zarr store (BioFile.to_zarr_store()), with chunks compressed with zstd
    and the codec listed in each array's zarr.json. Only get() compresses, which is all
    zarr-http-server uses. Don't read this store with zarr-python directly.

    `readers` is the BioFile's max_readers: how many chunks it can read at once.

    This relies on two internals of bffile's get(), which its public API doesn't promise.
    Recheck them when updating bffile:
    - A chunk is read with asyncio.to_thread, i.e. in the event loop's default thread
      pool. If no reader is free, the read waits there, holding its thread.
    - Everything else blocks the event loop: building metadata documents, and an array's
      first use, which asks a reader for the tile size."""

    def __init__(self, store: Store, readers: int):
        super().__init__(store)
        self._zstd = numcodecs.Zstd(level=ZSTD_LEVEL)
        # one metadata document at a time, so that concurrent first requests don't each
        # parse the OME metadata, which can be slow
        self._metadata_lock = threading.Lock()
        self._arrays: set[str] = set()  # arrays ready for chunk reads, e.g. "0/1"
        # free readers. Chunk requests wait here, not in a thread, so that a busy image
        # doesn't use up the threads other images need
        self._free = asyncio.Semaphore(readers)

    async def get(self, key, prototype, byte_range=None):
        if (array := array_of_chunk(key)) is not None:
            data = await self._get_chunk(array, key, prototype)
        elif key.rpartition("/")[2] in METADATA_DOCUMENTS:
            data = await asyncio.to_thread(self._get_metadata, key, prototype)
        else:
            # bffile would read some other keys as chunks (e.g. '+0/0/c/0/0'), which
            # would then be sent uncompressed
            return None
        if data is None:
            return None
        if byte_range is not None:  # a range of the compressed bytes
            data = apply_byte_range(data, byte_range)
        return prototype.buffer.from_bytes(data)

    async def _get_chunk(self, array: str, key: str, prototype) -> bytes | None:
        """The chunk, compressed with zstd; None if the key names no chunk.

        A read can't be stopped, so its slot is freed when it ends, even if the request is
        cancelled first. Until then its reader is busy, and another read would hold a
        thread waiting for it. Compression comes after, so it doesn't hold up the reader."""
        if array not in self._arrays:
            # an array's first use blocks, so do it in a thread, by fetching its zarr.json
            if await asyncio.to_thread(self._get_metadata, f"{array}/zarr.json", prototype) is None:
                return None  # the file has no such array
            self._arrays.add(array)
        await self._free.acquire()
        read = asyncio.ensure_future(super().get(key, prototype))
        read.add_done_callback(lambda _: self._free.release())
        buf = await asyncio.shield(read)
        return None if buf is None else await asyncio.to_thread(self._zstd.encode, buf.as_numpy_array())

    def _get_metadata(self, key: str, prototype) -> bytes | None:
        """A metadata document; None if the file has no such document. Blocking: call it in
        a worker thread, where bffile's get() runs in an event loop of its own."""
        with self._metadata_lock:
            buf = asyncio.run(super().get(key, prototype))
        if buf is None:
            return None
        data = buf.to_bytes()
        return with_zstd_codec(data) if key.endswith("zarr.json") else data


def array_of_chunk(key: str) -> str | None:
    """The array whose chunk the key names, e.g. '0/1' (series 0, resolution 1) for
    '0/1/c/0/0'; None if the key isn't under an array's c/. The file may have no such
    array or chunk. Only ASCII keys count: bffile accepts digits such as '²' as chunk
    indices, then raises an error converting them."""
    match key.split("/", 3):
        case [series, resolution, "c", _] if key.isascii() and series.isdigit() and resolution.isdigit():
            return f"{series}/{resolution}"
    return None


def with_zstd_codec(document: bytes) -> bytes:
    """The zarr.json document, with the zstd codec added if it is an array's."""
    metadata = json.loads(document)
    if metadata.get("node_type") != "array":
        return document
    metadata["codecs"].append(ZSTD_CODEC)
    return json.dumps(metadata).encode()


def apply_byte_range(data: bytes, byte_range: ByteRequest) -> bytes:
    """The part of `data` that a zarr ByteRequest names."""
    if isinstance(byte_range, RangeByteRequest):
        return data[byte_range.start:byte_range.end]
    if isinstance(byte_range, OffsetByteRequest):
        return data[byte_range.offset:]
    return data[max(0, len(data) - byte_range.suffix):]  # SuffixByteRequest


class ImageRouter:
    """ASGI app that sends each request for /<image file>/<key> to that image's Zarr store app,
    opening the file with Bio-Formats if it isn't open."""

    def __init__(self, root: pathlib.Path, *, max_open: int, readers: int):
        self.root = root.resolve()
        self.max_open = max_open
        self.readers = readers
        self.open_images: OrderedDict[str, Starlette] = OrderedDict()  # least -> most recently used
        self._opening: dict[str, asyncio.Task] = {}  # images being opened, shared by their requests
        self._rejected: set[str] = set()  # files Bio-Formats can't read, not tried again

    @staticmethod
    def split_request_path(url_path: str) -> Iterator[ImageRequest]:
        """Each way to split a URL path into an image and a key, shortest image first:
        '/a/image.czi.zarr/0/zarr.json' -> ('a', 'a', 'image.czi.zarr/0/zarr.json'),
        ('a/image.czi', 'a/image.czi.zarr', '0/zarr.json'), ... Nothing for a path with
        an empty, '.' or '..' segment."""
        parts = url_path.strip("/").split("/")
        if any(p in ("", ".", "..") for p in parts):
            return
        for i in range(1, len(parts) + 1):
            prefix = "/".join(parts[:i])
            yield ImageRequest(prefix.removesuffix(ZARR_URL_SUFFIX), prefix, "/".join(parts[i:]))

    def find_open_image(self, url_path: str) -> ImageRequest | None:
        """The URL path split at the open image it names, or None. Doesn't touch the
        filesystem, so requests for open images don't wait on it."""
        return next((r for r in self.split_request_path(url_path) if r.image in self.open_images), None)

    def find_image_file(self, url_path: str) -> ImageRequest | None:
        """The URL path split at the file it names under the root:
        '/a/image.czi.zarr/0/0/c/0/0/0/1/2' -> ImageRequest('a/image.czi', 'a/image.czi.zarr', '0/0/c/0/0/0/1/2').
        None if it names no file there. Blocking: checks the filesystem at each level of
        the path."""
        for request in self.split_request_path(url_path):
            path = self.root / request.image
            if path.is_file():
                # a symlink out of the root is treated as missing
                return request if path.resolve().is_relative_to(self.root) else None
            if not (self.root / request.prefix).is_dir():
                return None
        return None

    def make_image_app(self, image: str) -> Starlette | None:
        """The zarr-http-server app serving the image file, or None if Bio-Formats doesn't
        read its format. Blocking: opening the file parses its metadata, which can take
        seconds."""
        path = (self.root / image).resolve()
        log.info("opening %s", path)
        try:
            biofile = BioFile(path, max_readers=self.readers).open()
        except scyjava.jimport("loci.formats.UnknownFormatException"):
            return None
        # never closed here: its finalizer closes the readers once the image is evicted
        # and its last request is done
        return store_app(ZstdStore(biofile.to_zarr_store(tile_size="auto"), self.readers))

    async def get_image_app(self, image: str) -> Starlette | None:
        """The image's app, opened if needed; None if Bio-Formats doesn't read its format.
        Concurrent requests for an image share one open."""
        if image in self.open_images:
            self.open_images.move_to_end(image)
            return self.open_images[image]
        if image in self._rejected:
            return None
        if image not in self._opening:
            # its own task, so a client disconnecting mid-open doesn't cancel it for the rest
            self._opening[image] = asyncio.create_task(self._open_image(image))
        return await asyncio.shield(self._opening[image])

    async def _open_image(self, image: str) -> Starlette | None:
        """Open the image in a worker thread, then evict the least recently used images
        beyond max_open. None if Bio-Formats doesn't read its format."""
        try:
            app = await asyncio.to_thread(self.make_image_app, image)
        finally:
            del self._opening[image]  # a failed open is tried again on the next request
        if app is None:
            log.info("not a format Bio-Formats reads: %s", image)
            self._rejected.add(image)  # the files are assumed never to change
            return None
        self.open_images[image] = app
        while len(self.open_images) > self.max_open:
            log.info("evicting %s", self.open_images.popitem(last=False)[0])
        return app

    async def __call__(self, scope, receive, send):
        # not scope["path"], which includes root_path if this app is mounted under a prefix
        url_path = scope["path_params"]["path"]
        request = self.find_open_image(url_path)
        if request is None:
            request = await asyncio.to_thread(self.find_image_file, url_path)
        if request is None:
            return await PlainTextResponse("Not found", 404)(scope, receive, send)
        try:
            app = await self.get_image_app(request.image)
        except Exception as exc:
            log.warning("could not open %s: %s", request.image, exc)
            return await PlainTextResponse(f"Could not open {request.image}", 500)(scope, receive, send)
        if app is None:  # not a format Bio-Formats reads: answered like a missing file
            return await PlainTextResponse("Not found", 404)(scope, receive, send)
        # as if the image's app were mounted at /<prefix>: Starlette routes on scope["path"]
        # with root_path removed, which leaves /<key>
        mount = scope.get("root_path", "") + "/" + request.prefix
        await app(dict(scope, root_path=mount), receive, send)


def build_app(root: pathlib.Path, *, max_open: int, readers: int, max_reads: int,
              status: bool) -> Starlette:
    """The server's ASGI app: the image router, /_status, and CORS for browser clients.

    Blocking work runs in the event loop's default thread pool, sized to max_reads at
    startup. Startup doesn't run for a mounted app, so an app that mounts this one must
    size the pool itself."""
    router = ImageRouter(root, max_open=max_open, readers=readers)

    @contextlib.asynccontextmanager
    async def lifespan(app):
        asyncio.get_running_loop().set_default_executor(
            ThreadPoolExecutor(max_reads, thread_name_prefix="read"))
        yield

    async def status_page(request):
        return JSONResponse({"root": str(router.root),
                             "max_open": router.max_open,
                             "readers": router.readers,
                             "max_reads": max_reads,
                             "bioformats": BioFile.bioformats_version(),
                             "open": list(router.open_images)})

    routes = [Route("/{path:path}", router, methods=["GET", "HEAD"])]
    if status:
        routes.insert(0, Route("/_status", status_page, methods=["GET"]))
    # CORS on the outer app, so preflights and 404s get the headers without opening an image
    cors = Middleware(CORSMiddleware, allow_origins=["*"], allow_methods=["GET", "HEAD"],
                      allow_headers=["Range"], expose_headers=["Content-Range"])
    return Starlette(routes=routes, middleware=[cors], lifespan=lifespan)


@click.command(context_settings={"auto_envvar_prefix": "BFFILE_SERVE", "show_default": True})
@click.argument("root", envvar="BFFILE_SERVE_ROOT",
                type=click.Path(exists=True, file_okay=False, path_type=pathlib.Path))
@click.option("-p", "--port", default=9876, show_envvar=True)
@click.option("--host", default="0.0.0.0", show_envvar=True)
@click.option("-n", "--max-open", default=32, type=click.IntRange(min=1), show_envvar=True,
              help="Images kept open at once (least recently used are evicted).")
@click.option("-r", "--readers", default=4, type=click.IntRange(min=1), show_envvar=True,
              help="Most Bio-Formats readers per image, which read its chunks in parallel, "
                   "each with its own open file.")
@click.option("--max-reads", default=32, type=click.IntRange(min=1), show_envvar=True,
              help="Worker threads reading and compressing, across all images.")
@click.option("--status/--no-status", default=True, show_envvar=True,
              help="Serve /_status, which lists open images' file names.")
@click.option("--access-log/--no-access-log", default=True, show_envvar=True,
              help="Log every request (one line per chunk). Turn off when a load balancer "
                   "or proxy in front already logs requests.")
def main(root, port, host, max_open, readers, max_reads, status, access_log):
    """Serve the image files under ROOT (or $BFFILE_SERVE_ROOT) as read-only Zarr v3
    stores, read and decoded by Bio-Formats, with chunks compressed with zstd."""
    logging.basicConfig(level=logging.INFO, format="%(levelname)s: %(message)s")
    # bffile's logger also carries Bio-Formats' messages. Show only warnings and above,
    # and only once: the logger has its own handler
    logging.getLogger("bffile").setLevel(logging.WARNING)
    logging.getLogger("bffile").propagate = False
    # start the JVM now, not in the first request (the first run downloads Java and
    # Bio-Formats)
    log.info("Bio-Formats %s", BioFile.bioformats_version())
    # uvicorn shuts down, then re-raises the signal that stopped it. This makes SIGTERM
    # (Cloud Run's stop) a KeyboardInterrupt, like Ctrl-C, for a clean exit
    signal.signal(signal.SIGTERM, signal.default_int_handler)
    try:
        serve(build_app(root, max_open=max_open, readers=readers, max_reads=max_reads,
                        status=status), host=host, port=port,
              uvicorn_options={"access_log": access_log})
    except KeyboardInterrupt:
        pass


if __name__ == "__main__":
    main()
