#!/usr/bin/env python3
import zipfile
import os
import subprocess
import sys
import time

# Define the project root directory
project_dir = r"C:\Users\ADVIKA\AppData\Local\Claude-3p\local-agent-mode-sessions\c1fb576d\00000000\9e910c80\outputs"

# Try using system zip command first (more reliable and faster)
zip_path = os.path.join(project_dir, "nse_fno_momentum_bot_complete.zip")

print(f"Creating zip from: {project_dir}")
print(f"Output will be: {zip_path}")
print("-" * 60)

try:
    # Use subprocess to call zip command with maximum compression
    start_time = time.time()

    result = subprocess.run(
        ["zip", "-r", "-9", zip_path, "."],
        cwd=project_dir,
        capture_output=True,
        text=True,
        timeout=120
    )

    elapsed = time.time() - start_time

    if result.returncode == 0 and os.path.exists(zip_path):
        size_bytes = os.path.getsize(zip_path)
        print(f"\n✓ Zip created successfully in {elapsed:.1f}s")
        print(f"✓ Path: {zip_path}")
        print(f"✓ Size: {size_bytes / 1024:.1f} KB ({size_bytes / 1024 / 1024:.2f} MB)")

        # List first 20 entries
        list_result = subprocess.run(
            ["zip", "-l", zip_path],
            cwd=project_dir,
            capture_output=True,
            text=True,
            timeout=30
        )
        if list_result.returncode == 0:
            print(f"\nZip entries (first 20):")
            lines = list_result.stdout.split('\n')
            for line in lines[:20]:
                if line.strip():
                    print(f"  {line}")

            total_lines = len([l for l in lines if l.strip()])
            if total_lines > 20:
                print(f"  ... and {total_lines - 20} more entries")

        sys.exit(0)
    else:
        print(f"\nzip command returned code: {result.returncode}", file=sys.stderr)
        if result.stderr:
            print(f"stderr: {result.stderr}", file=sys.stderr)
        # Fall back to Python zipfile
        raise Exception("zip command failed")

except FileNotFoundError:
    print("\nzip command not found, using Python fallback...", file=sys.stderr)
    import zipfile as zf_module

    zip_path = os.path.join(project_dir, "nse_fno_momentum_bot_complete.zip")
    start_time = time.time()

    try:
        with zf_module.ZipFile(zip_path, 'w', zf_module.ZIP_DEFLATED) as zf:
            # Add all relevant files from the project
            all_files = []

            for root, dirs, files in os.walk(project_dir):
                # Skip __pycache__ and .git
                dirs[:] = [d for d in dirs if d not in ['__pycache__', '.git']]

                for file in files:
                    fpath = os.path.join(root, file)
                    relpath = os.path.relpath(fpath, project_dir)

                    # Include key files
                    include = False
                    if file.endswith('.py'):
                        include = True
                    elif file in ['requirements.txt', 'render.yaml', '.env.example', 'README.md', 'main.py']:
                        include = True
                    elif file.endswith('.skill'):
                        include = True

                    # Include __init__.py for all packages
                    if '/__init__.py' in relpath:
                        include = True

                    # Include config and init files
                    if any(x in relpath for x in ['config.py', '.env.example']):
                        include = True

                    if include:
                        all_files.append(fpath)

            # Sort for consistent ordering
            all_files.sort()

            print(f"Adding {len(all_files)} files to zip...")

            for fpath in all_files:
                relpath = os.path.relpath(fpath, project_dir)
                zf.write(fpath, relpath)

            # Verify by reading back
            verify_count = len(zf_module.ZipFile(zip_path, 'r').infolist())
            print(f"✓ Zip created with {verify_count} entries")

        elapsed = time.time() - start_time
        size_bytes = os.path.getsize(zip_path)

        print(f"\n✓ Zip created via Python in {elapsed:.1f}s")
        print(f"✓ Size: {size_bytes / 1024:.1f} KB ({size_bytes / 1024 / 1024:.2f} MB)")

        # List contents
        with zf_module.ZipFile(zip_path, 'r') as vf:
            print(f"\nSample entries:")
            for i, info in enumerate(vf.infolist()[:15]):
                print(f"  - {info.filename}")
            if len(vf.infolist()) > 15:
                print(f"  ... and {len(vf.infolist()) - 15} more")

        sys.exit(0)

    except Exception as e2:
        print(f"✗ Python zipfallback failed: {e2}", file=sys.stderr)
        import traceback
        traceback.print_exc(file=sys.stderr)
        sys.exit(1)

except Exception as e:
    print(f"\n✗ Unexpected error: {e}", file=sys.stderr)
    import traceback
    traceback.print_exc(file=sys.stderr)
    sys.exit(1)