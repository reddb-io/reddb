---
"@reddb-io/cli": patch
---

Publish the server container image as a static binary on a base without Debian's libc or OpenSSL packages. Settings, ports, volumes, user and health check stay the same. On AMD64, expect about 11% more server CPU time and up to 4% fewer requests per second than the previous glibc image in our benchmark. Version and `latest` tags for the server and client images now move only after the vulnerability scan passes on every platform.
