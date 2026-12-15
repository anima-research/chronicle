- The blobs an open store keeps in memory take at most 64 MiB. The cache was
  limited only by their number, 1,000 by default, so reading many large
  blobs could hold gigabytes. A larger blob is read from its file each time.
