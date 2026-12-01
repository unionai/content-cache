package metadb

import "syscall"

// mmapFlags reads the file into the page cache in one sequential pass when it
// is mapped. bbolt disables read-ahead on the mapping, so without it the
// freelist rebuild on open faults in every live page with its own disk read.
const mmapFlags = syscall.MAP_POPULATE
