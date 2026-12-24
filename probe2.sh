# probe2.sh PID   60 s into the load: 25 s of every write with its place and the first bytes of the page.
P=$1; sleep 60; cat /proc/$P/io > io0; date +%s.%N >> io0
sudo timeout -s INT 25 strace -f --seccomp-bpf -yy -T -ttt -e trace=lseek,pwrite64,pwritev,pwritev2,write,writev,fsync,fdatasync,sync_file_range,fallocate,ftruncate,io_uring_enter,copy_file_range,sendfile,rename,pread64,read -xx -s 12 -p $P -o strace.txt >/dev/null 2>&1 || true
cat /proc/$P/io > io1; date +%s.%N >> io1; true
