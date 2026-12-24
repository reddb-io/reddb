# probe.sh PID   60 s into the load: 40 s of CPU samples, then 5 s of writes by file.
P=$1; sleep 60
sudo perf record -F 499 -e cpu-clock -g --call-graph fp -p $P -o perf.data -- sleep 40 >/dev/null 2>&1
sudo timeout -s INT 8 strace -f -y -T -e trace=pwrite64,pwritev,pwritev2,write,fsync,fdatasync,sync_file_range,pread64,preadv -p $P -o strace.txt >/dev/null 2>&1; true
