import asyncio
import json
import argparse
import aiohttp
from pathlib import Path
from datetime import datetime, timedelta
from reolink_aio.api import Host
from reolink_aio.enums import VodRequestType
from reolink_aio.exceptions import ApiError

def parse_file_size(metadata):
    """
    Safely extracts file size in bytes from metadata.
    Returns 0 if missing or invalid.
    """
    try:
        return int(metadata.get('size', 0))
    except (ValueError, TypeError):
        return 0

def parse_datetime(dt_str):
    """
    Parses a date string using ISO format (YYYY-MM-DD or YYYY-MM-DD HH:MM:SS).
    """
    try:
        return datetime.fromisoformat(dt_str)
    except ValueError:
        raise argparse.ArgumentTypeError(f"Invalid date format: {dt_str}. Use ISO format (YYYY-MM-DD or YYYY-MM-DD HH:MM:SS).")

async def download_file_atomic(session, url, dest_path, retries=3, retry_delay=5.0):
    """
    Downloads a file to a temporary .part file, then renames it to the final
    destination only upon successful completion. Includes retry logic.
    """
    temp_path = dest_path.with_name(dest_path.name + ".part")

    for attempt in range(1, retries + 1):
        try:
            # Disable SSL verification for local IP camera downloads
            async with session.get(url, timeout=900, ssl=False) as response:
                if response.status == 200:
                    with temp_path.open('wb') as f:
                        while True:
                            chunk = await response.content.read(1024 * 64)
                            if not chunk:
                                break
                            f.write(chunk)

                    # Download complete, rename to final filename
                    temp_path.rename(dest_path)
                    return True
                else:
                    print(f"    [!] HTTP {response.status} (Attempt {attempt}/{retries})")

        except Exception as e:
            print(f"    [!] Download error: {e} (Attempt {attempt}/{retries})")
            if attempt < retries:
                await asyncio.sleep(retry_delay)

        finally:
            # Cleanup temp file on failure or before retry
            if not dest_path.exists() and temp_path.exists():
                try:
                    temp_path.unlink()
                except OSError:
                    pass

    return False

async def main():
    parser = argparse.ArgumentParser(description="Download Reolink SD card media and metadata.")

    # Connection args
    parser.add_argument("--ip", required=True, help="Camera IP address")
    parser.add_argument("--username", default="admin", help="Camera username")
    parser.add_argument("--password", required=True, help="Camera password")
    parser.add_argument("--channel", type=int, default=0, help="Channel (0 for standalone, 1+ for NVR)")

    # Time window args (Mutually exclusive)
    time_group = parser.add_mutually_exclusive_group()
    time_group.add_argument("--days", type=int, default=1, help="Days to search back (default: 1)")
    time_group.add_argument("--start-time", type=parse_datetime, help="Start time (YYYY-MM-DD or ISO)")

    parser.add_argument("--end-time", type=parse_datetime, default=None, help="End time (YYYY-MM-DD or ISO). Defaults to now.")

    # Filtering args
    parser.add_argument("--newest-n", type=int, default=None, help="Download only the N newest files found in the range.")
    parser.add_argument("--stream", nargs="+", choices=["main", "sub", "ext"], default=["main", "sub"], help="Streams to search.")

    # Output args
    parser.add_argument("--out-dir", default="./reolink_backups", help="Output directory root")

    # Action flags
    parser.add_argument("--videos", action=argparse.BooleanOptionalAction, default=True, help="Download video/media files.")
    parser.add_argument("--metadata", action=argparse.BooleanOptionalAction, default=True, help="Write metadata JSON files.")

    # Retry args
    parser.add_argument("--retries", type=int, default=3, help="Number of retries for operations")
    parser.add_argument("--retry-delay", type=float, default=5.0, help="Seconds to wait between retries")

    args = parser.parse_args()

    base_dir = Path(args.out_dir)
    base_dir.mkdir(parents=True, exist_ok=True)

    # Initialize Host (allow library to auto-negotiate protocol, but set generous timeout)
    host = Host(args.ip, args.username, args.password, timeout=60)

    try:
        print(f"Connecting to {args.ip}...")
        await host.get_host_data()
        print(f"Connected: {host.nvr_name} (Model: {host.model})")

        # Determine Search Window
        now = datetime.now()
        if args.start_time:
            start_time = args.start_time
            end_time = args.end_time if args.end_time else now
        else:
            # Default to --days logic (Full days logic)
            # This prevents the camera from filtering out files that overlap day boundaries.
            end_time = now.replace(hour=23, minute=59, second=59, microsecond=0)
            start_date_raw = now - timedelta(days=args.days)
            start_time = start_date_raw.replace(hour=0, minute=0, second=0, microsecond=0)

        print(f"Search Window: {start_time} -> {end_time}")

        all_vod_files = []

        # Search Loop
        for stream in args.stream:
            print(f"Searching Channel {args.channel} ({stream} stream)...")

            # Retry loop for the Search command which can be unstable on some firmware
            for attempt in range(1, args.retries + 1):
                try:
                    _, vod_files = await host.request_vod_files(
                        channel=args.channel,
                        start=start_time,
                        end=end_time,
                        stream=stream,
                    )

                    if vod_files:
                        print(f"  -> Found {len(vod_files)} files in {stream} stream.")
                        # Tag file object with stream name for later folder creation
                        for f in vod_files:
                            f.stream_name = stream
                        all_vod_files.extend(vod_files)
                    else:
                        print(f"  -> No files in {stream} stream.")

                    break # Success, exit retry loop

                except ApiError as e:
                    print(f"  [Attempt {attempt}/{args.retries}] Search failed: {e}")
                    if attempt < args.retries:
                        await asyncio.sleep(args.retry_delay)
                except Exception as e:
                    print(f"  [!] Unexpected error searching {stream}: {e}")
                    break

        if not all_vod_files:
            print("\nNo files found in any stream.")
            return

        # Sort files by start_time (newest first)
        # VOD_file has a 'start_time' (datetime) attribute per typings.py
        all_vod_files.sort(key=lambda x: x.start_time, reverse=True)

        # Apply Newest-N Limit
        if args.newest_n and len(all_vod_files) > args.newest_n:
            print(f"Limiting results to the {args.newest_n} newest files.")
            all_vod_files = all_vod_files[:args.newest_n]

        # --- Filter existing files and calculate total size ---
        files_to_download = []
        skipped_count = 0
        total_files_in_scope = len(all_vod_files)

        print(f"\nAnalyzing {total_files_in_scope} files...")

        for file_obj in all_vod_files:
            remote_filename = file_obj.file_name
            clean_filename = remote_filename.lstrip('/')

            # Subdir structure: out_dir/{stream}/{remote_path}
            stream_dir = base_dir / file_obj.stream_name
            media_path = stream_dir / clean_filename
            json_path = media_path.with_suffix('.json')

            # Determine if work is needed
            video_done = not args.videos or media_path.exists()
            json_done = not args.metadata or json_path.exists()

            if video_done and json_done:
                skipped_count += 1
            else:
                files_to_download.append(file_obj)

        if not files_to_download:
            print("All requested files/metadata already exist. Sync complete.")
            return

        # Calculate sizes for progress
        total_bytes_to_download = 0
        has_invalid_size = False

        if args.videos:
            for f in files_to_download:
                remote_filename = f.file_name
                clean_filename = remote_filename.lstrip('/')
                stream_dir = base_dir / f.stream_name
                media_path = stream_dir / clean_filename

                # Only count size if we actually plan to download the video
                if not media_path.exists():
                    s = parse_file_size(f.data)
                    if s <= 0:
                        has_invalid_size = True
                    total_bytes_to_download += s

        bytes_downloaded_so_far = 0

        print(f"Skipping {skipped_count} fully synced entries.")
        print(f"Queueing {len(files_to_download)} entries for processing.\n")

        async with aiohttp.ClientSession() as session:
            for idx, file_obj in enumerate(files_to_download):
                remote_filename = file_obj.file_name
                metadata = file_obj.data
                file_size = parse_file_size(metadata)

                clean_filename = remote_filename.lstrip('/')
                stream_dir = base_dir / file_obj.stream_name
                media_path = stream_dir / clean_filename
                json_path = media_path.with_suffix('.json')

                # Calculate progress
                if args.videos and not has_invalid_size and total_bytes_to_download > 0:
                    percent_complete = (bytes_downloaded_so_far / total_bytes_to_download) * 100
                    percent_str = f"{percent_complete:.1f}%"
                elif not args.videos:
                    # If video downloading is disabled, progress based on count
                    percent_complete = (idx / len(files_to_download)) * 100
                    percent_str = f"{percent_complete:.1f}%"
                else:
                    percent_str = "?%"

                current_file_number = skipped_count + idx + 1

                print(f"{percent_str} done; processing {current_file_number} of {total_files_in_scope}: {file_obj.stream_name}/{clean_filename}")

                # Ensure directory exists
                if not media_path.parent.exists():
                    media_path.parent.mkdir(parents=True, exist_ok=True)

                # 1. Save Metadata
                if args.metadata and not json_path.exists():
                    try:
                        json_path.write_text(
                            json.dumps(metadata, indent=4, default=str),
                            encoding='utf-8',
                        )
                    except Exception as e:
                        print(f"    [!] Failed to save metadata: {e}")

                # 2. Download Media
                if args.videos and not media_path.exists():
                    try:
                        _, download_url = await host.get_vod_source(
                            args.channel,
                            remote_filename,
                            request_type=VodRequestType.DOWNLOAD,
                        )

                        if download_url:
                            success = await download_file_atomic(
                                session,
                                download_url,
                                media_path,
                                retries=args.retries,
                                retry_delay=args.retry_delay,
                            )
                            if success:
                                bytes_downloaded_so_far += file_size
                            else:
                                print(f"    [!] Failed to download after {args.retries} retries")
                        else:
                            print(f"    [!] No URL returned for file")

                    except Exception as e:
                        print(f"    [!] Error initiating download: {e}")

    finally:
        await host.logout()
        print("\nDone.")

if __name__ == "__main__":
    asyncio.run(main())
