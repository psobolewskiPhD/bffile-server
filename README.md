# bffile-server

`serve_bffile_zstd.py` serves every image file under a directory as a read-only
Zarr v3 store over HTTP.

It uses [bffile](https://github.com/imaging-formats/bffile), which wraps
[Bio-Formats](https://www.openmicroscopy.org/bio-formats/), to read image files in
any of the ~150 formats Bio-Formats supports (SVS, NDPI, OME-TIFF, QPTIFF, CZI, LIF,
ND2, ...). bffile presents each file as an OME-Zarr (NGFF v0.5) hierarchy:
bioformats2raw layout, one multiscales group per series. The script serves that
hierarchy with [zarr-http-server](https://github.com/zarr-developers/zarr-python/tree/main/packages/zarr-http-server).

Each chunk is decoded by Bio-Formats on request and compressed with zstd, zarr-python's
default codec for Zarr v3 (here at level 1, for speed). Clients need no extra codecs:
zarr-python, zarrita.js and vizarr can decode it as is. For three test files (SVS,
QPTIFF, LIF), zstd sent 2.6-8x fewer bytes than uncompressed chunks, with no measurable
loss of throughput on a 4-reader local server.

This script started as a hand-rolled proof of concept that was further developed
and tested with use of Claude Opus 5.5.

## Running

The script declares its own dependencies, so it runs with
[uv](https://docs.astral.sh/uv/). On first use, bffile (through scyjava) downloads a
Java runtime and the latest Bio-Formats release; they are cached for later runs. Set
`BIOFORMATS_VERSION` (such as `9.0.0`) to use a specific release.

```sh
uv run serve_bffile_zstd.py /path/to/images
```

The server listens on port 9876 by default. Run with `--help` for all options.

## URLs

For an image at `/path/to/images/a/image.svs`:

```
GET /a/image.svs/zarr.json                   root group metadata
GET /a/image.svs/0/zarr.json                 series 0: multiscales metadata
GET /a/image.svs/0/0/c/0/1/2                 one chunk of series 0, resolution 0
GET /a/image.svs/OME/METADATA.ome.xml        the file's OME-XML metadata
GET /a/image.svs.zarr/...                    the same store, for clients that need a .zarr URL
GET /_status                                 settings, and the images currently open
```

A chunk's URL has one index per axis, in the order T, C, Z, Y, X. Axes of size 1 are
left out, so the SVS above has only C, Y and X.

A file in a format Bio-Formats doesn't recognize returns 404, the same as a missing
file. One it recognizes but fails to open returns 500. A multi-file format (such as
.vsi with its folder) is served at its main file.

## How it reads

- **Chunks** use bffile's `tile_size="auto"`, since Bio-Formats decodes whole
  native tiles whatever region is asked for. Native tiles are grouped up to 512 pixels
  a side (480x480 for an SVS with 240x240 tiles); larger ones are kept whole (1024x1024
  in some CZI files, the whole plane in LIF). Formats without native tiles (such as ND2
  or PNG) get full-width bands, made of strips of about 1 MiB grouped the same way. T, C
  and Z are chunked by 1, but RGB samples, which are served as channels, share a chunk.
- **Readers**: a Bio-Formats reader reads one chunk at a time, so each open image
  has up to `--readers` of them (bffile's `max_readers`), each with its own open file,
  that read its chunks in parallel. bffile opens them as needed; the first also reads
  the metadata. See [Tuning](#tuning) for how many to use. Up to `--max-open` images
  are kept open, least recently used are closed first, so up to `--max-open` x
  `--readers` files are open at once.
- **Garbage collection**: JPype, which bffile uses to call Java, runs a full Python
  garbage collection after Java ones, which stalls every read. JPype 1.8 throttles
  them ([jpype#1509](https://github.com/jpype-project/jpype/pull/1509)), and the server
  requires 1.8.1 or later: it served 1.1-1.6x the chunks per second of JPype 1.7.1. See
  [jpype#1197](https://github.com/jpype-project/jpype/issues/1197) and
  [jpype#1506](https://github.com/jpype-project/jpype/issues/1506).

## Options

| Option | Default | Description |
| --- | --- | --- |
| `ROOT` | | Directory of image files to serve |
| `-p`, `--port` | 9876 | Port to listen on |
| `--host` | 0.0.0.0 | Address to listen on |
| `-n`, `--max-open` | 32 | Images kept open at once; least recently used are closed first |
| `-r`, `--readers` | 4 | Most Bio-Formats readers per image, which read its chunks in parallel |
| `--max-reads` | 32 | Worker threads for reading, compressing and other blocking work, across all images |
| `--status/--no-status` | `--status` | Serve `/_status` |
| `--access-log/--no-access-log` | `--access-log` | Log every request (one line per chunk) |

Turn off the access log when a load balancer or proxy in front already logs requests.
The server still logs the images it opens and evicts, files it can't read or open, and
warnings and errors from bffile and Bio-Formats. This mainly makes the log shorter:
throughput improves (by roughly 10%) only for chunks that are cheap to decode, such as
uncompressed ones.

Each option can also be set with an environment variable named `BFFILE_SERVE_<OPTION>`,
for example `BFFILE_SERVE_ROOT` or `BFFILE_SERVE_READERS`. A command-line flag takes
precedence.

All of a file's metadata is served, including its OME-XML (`OME/METADATA.ome.xml`).
Keep the server private, like the image files themselves.

## Tuning

- `--readers` limits how many chunks of **one image** are read at once.
- `--max-reads` limits how many threads work at once for **all images**. Each chunk
  being read uses one, as does compressing a chunk, reading metadata or opening an
  image. Requests waiting for a reader don't use one.

So at most `--readers` x busy images chunks are read at once, and never more than
`--max-reads`. Set `--max-reads` to at least `--readers` x the images you expect to be
busy at once, plus some to spare.

How many readers help depends on what limits reading:

- **Local disk: CPU cores.** Decoding takes most of the time, so more readers only help
  if there are cores to run them. The default of 4 suits most machines; 8 can add a
  little with 2 or more cores.
- **Slow storage, such as a mounted bucket: waiting.** Readers mostly wait for data, so
  more of them help even on one core. A second core adds little below 32 readers.
  Start with `--readers 16 --max-reads 64`, then measure on your own storage.

Chunks per second for one SVS file, in the Docker image on an arm64 VM (slow storage
was simulated, with a 25 ms delay per read; `--max-reads 64`):

| Cores | Local, 1 reader | Local, 4 | Local, 8 | Slow, 4 readers | Slow, 16 | Slow, 32 |
| --- | --- | --- | --- | --- | --- | --- |
| 1 | 169 | 179 | 181 | 31 | 119 | 173 |
| 2 | 200 | 313 | 383 | 29 | 136 | 271 |
| 4 | 214 | 531 | 590 | 29 | 135 | 275 |

Each reader also takes memory and an open file, for every open image. If memory runs
short, lower `--max-open` first.

## Docker

The `Dockerfile` builds an image for Google Cloud Run. The dependencies are installed,
and Java and the Bio-Formats jars downloaded, in a build stage; only the resulting
environment and caches are copied into the final image, so a cold start
downloads nothing. Bio-Formats is pinned to 9.0.0 (`BIOFORMATS_VERSION`), and runs
on Java 21 (Zulu JRE; `BFF_JAVA_VERSION`), the version it is built with. The image
expects the images mounted at `/images`, keeps at most 12 images open
(`BFFILE_SERVE_MAX_OPEN`), doesn't serve `/_status` (`BFFILE_SERVE_STATUS`), and listens
on `$PORT` (8080 by default). The access log is off (`BFFILE_SERVE_ACCESS_LOG`), since
Cloud Run logs requests itself.

For 5-10 concurrent users, CPU and memory measured locally suggest 4 vCPU and
8 GiB, a single instance (min-instances = max-instances = 1, since each instance has
its own open images and readers) with CPU always allocated, and a request concurrency
of at least 200 (zarr-python, for one, fetches up to 10 chunks at once). If `/images` is a
mounted bucket, also set `BFFILE_SERVE_READERS=16` and `BFFILE_SERVE_MAX_READS=64` as a
starting point (see [Tuning](#tuning)).

## License

The code in this repository is licensed under the MIT License (see `LICENSE`).

It does not include its dependencies, which are installed when the script runs or the
image is built, each under its own license. Notably, bffile is BSD-3-Clause, but by
default downloads Bio-Formats' `formats-gpl` jars, licensed under the GPL v2 or
later; this server needs them, since the readers for SVS, NDPI, CZI, LIF and ND2 are
among them. The Docker image built from the `Dockerfile` therefore contains
GPL-licensed software (Bio-Formats 9.0.0, and the Zulu OpenJDK runtime, GPLv2 with
the Classpath Exception). Running the image is fine; but if you distribute it, for example in a public registry, you must comply with those licenses.
