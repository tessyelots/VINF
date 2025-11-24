import bz2
import shutil
import time

print("Decompressing enwiki-latest-pages-articles.xml.bz2")
print("This will take 10-15 minutes and produce ~85GB file")
print("Progress updates every 1GB decompressed...\n")

start = time.time()
bytes_written = 0

with bz2.open('enwiki-latest-pages-articles.xml.bz2', 'rb') as inp:
    with open('enwiki-latest-pages-articles.xml', 'wb') as out:
        while True:
            chunk = inp.read(1024 * 1024)  # 1MB chunks
            if not chunk:
                break
            out.write(chunk)
            bytes_written += len(chunk)
            
            # Print progress every 1GB
            if bytes_written % (1024 * 1024 * 1024) == 0:
                gb = bytes_written / (1024 * 1024 * 1024)
                elapsed = time.time() - start
                rate = bytes_written / elapsed / (1024 * 1024)
                print(f"  {gb:.0f} GB written ({rate:.1f} MB/s)")

total_time = time.time() - start
final_gb = bytes_written / (1024 * 1024 * 1024)
avg_rate = bytes_written / total_time / (1024 * 1024)

print(f"\nDone! {final_gb:.1f} GB in {total_time/60:.1f} minutes ({avg_rate:.1f} MB/s)")
