# Reolink AIO Archiver

Command line program to download video recordings and metadata from Reolink cameras (and NVRs) to your local machine.

It uses the `reolink-aio` library to communicate with the cameras.

The program allows you to use the camera's builtin feature to record to SD-card (and cyclically overwrite old files), while periodically backing up those files as a pull-style backup for archiving.
This is useful because current Reolink cameras offer FTP(s) as the only push-style backup mechanism, and that does not push pre-existing videos from before you enabled that feature (and likely may also miss pushing locally recorded videos during periods of lost networking or reboots).

### Features

* Fast incremental re-runs by caching camera metadata locally (the Reolink API is very slow to query info about _all_ videos stored on the camera).
* Skips downloading videos that are already downloaded.
* Can download video metadata as JSON, including what type of event triggered a recording (e.g. `MOTION`, see `reolink-aio`'s `VOD_trigger` class to understand that).

## Usage

Download recordings from the last 10 years:

```bash
reolink-aio-archiver --ask-password --ip 192.168.1.100 --username admin --use-https --ask-password --out-dir reolink-archive-mycam1/ --cache-file reolink-aio-archiver-cache.sqlite --days 3650
```

See `reolink-aio-archiver --help` for all available options.

## Installation

You can install this tool directly from the source directory:

```bash
pip install .
```

(You may want to use a [venv](https://docs.python.org/3/library/venv.html) to install the programm non-globally.)

Or if you are developing, you might want to install it in editable mode:

```bash
pip install -e .
```

## AI note

I used this project to test the current state of agentic coding with LLMs.
Most of the code is AI-generated.
All of it is reviewed by me (pre-AI programmer) and tested against my cameras.
