# probe.sh PID   60 s into the load: 12 s of writes by file, with the thread that makes them.
P=$1; sleep 60
sudo timeout -s INT 12 strace -f -y -T -ttt -e trace=pwrite64,pwritev,pwritev2,write,writev,fsync,fdatasync,sync_file_range,fallocate,ftruncate -s 0 -p $P -o strace.txt >/dev/null 2>&1; true
