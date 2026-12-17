#!/usr/bin/env python3
"""
Create zip archive of NSE F&O Momentum Explosion Signal Bot
Run from the project root directory.
"""
import zipfile
import os
import sys

# Get the directory where this script is located
script_dir = os.path.dirname(os.path.abspath(__file__))

# Change to script directory
os.chdir(script_dir)

# Define all files to include
files_to_include = []

# Add root level files
root_files = [
    "requirements.txt",
    "config.py",
    "main.py",
    "render.yaml",
    ".env.example",
    "README.md",
    "create_zip_final.py",
]

for f in root_files:
    if os.path.exists(f):
        files_to_include.append((f, f))

# Add directories recursively
directories = [
    "candles",
    "indicators",
    "strategies",
    "market_data",
    "notifications",
    "database",
    "nse_fno_momentum_bot",
    "app"
]

for dirname in directories:
    dirpath = os.path.join(script_dir, dirname)
    if os.path.isdir(dirpath):
        for root, dirs, files in os.walk(dirpath):
            # Skip __pycache__ and .git
            dirs[:] = [d for d in dirs if d not in ['__pycache__', '.git', 'outputs']]

            for file in files:
                # Only include Python files and key config files
                if file.endswith('.py') or file in ['__init__.py']:
                    full_path = os.path.join(root, file)
                    rel_path = os.path.relpath(full_path, script_dir)
                    files_to_include.append((full_path, rel_path))

# Create the zip
zip_path = os.path.join(script_dir, "nse_fno_momentum_bot_complete.zip")

print(f"Creating zip archive: {zip_path}")
print(f"Total files to add: {len(files_to_include)}")

try:
    with zipfile.ZipFile(zip_path, 'w', zipfile.ZIP_DEFLATED) as zf:
        for full_path, rel_path in files_to_include:
            zf.write(full_path, rel_path)
            print(f"  Added: {rel_path}")

    size = os.path.getsize(zip_path)
    print(f"\n✓ SUCCESS: Created {zip_path}")
    print(f"  Size: {size / 1024:.1f} KB ({size / 1024 / 1024:.2f} MB)")
    print(f"  Files: {len(files_to_include)}")

    # Verify
    with zipfile.ZipFile(zip_path, 'r') as verify:
        print(f"  Verified entries: {len(verify.infolist())}")

except Exception as e:
    print(f"\n✗ ERROR: {e}")
    import traceback
    traceback.print_exc()
    sys.exit(1)

print("\nDone!")