/*
 * Power-cut model for the local-durability test (tests/power_cut.rs).
 *
 * Preloaded into a child process, this library watches the file-system calls
 * that change what survives a power loss and answers one question when the
 * process exits: which files and directory entries under POWERCUT_ROOT would
 * a power cut at this instant take away?
 *
 * The model is POSIX's, the weakest a file system may implement:
 *   - written file data is lost until fsync/fdatasync of that file;
 *   - a directory entry made by creat, mkdir, link or rename is lost until
 *     fsync of the directory that holds it.
 * Entries of files that were deleted again (staging files) are not reported.
 * Each loss is one line of POWERCUT_REPORT: "DATA <path>" or "NAME <path>".
 * POWERCUT_STATS, when set, names a file that receives the count of fsync
 * calls on files and on directories ("files=N dirs=M").
 *
 * Linux and glibc only. It interposes through dlsym(RTLD_NEXT).
 */
#define _GNU_SOURCE
#include <dlfcn.h>
#include <errno.h>
#include <fcntl.h>
#include <limits.h>
#include <pthread.h>
#include <stdarg.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/stat.h>
#include <sys/syscall.h>
#include <sys/types.h>
#include <sys/uio.h>
#include <unistd.h>

typedef struct {
    dev_t dev;
    ino_t ino;
    char *path;
} Inode;

static pthread_mutex_t lock = PTHREAD_MUTEX_INITIALIZER;
static Inode *dirty = NULL;     /* inodes with unsynced data */
static size_t dirty_n = 0, dirty_cap = 0;
static char **names = NULL;     /* paths whose directory entry is unsynced */
static size_t names_n = 0, names_cap = 0;
static char root[PATH_MAX];
static size_t root_len = 0;
static unsigned long sync_files = 0, sync_dirs = 0; /* for POWERCUT_STATS */
static __thread int busy = 0;   /* our own bookkeeping must not recurse */

#define REAL(ret, name, args)                                   \
    static ret(*real_##name) args;                              \
    if (!real_##name) real_##name = dlsym(RTLD_NEXT, #name)

static int under_root(const char *path) {
    return root_len && strncmp(path, root, root_len) == 0 &&
           (path[root_len] == '/' || path[root_len] == '\0');
}

static int fd_path(int fd, char *out) {
    char link[64];
    snprintf(link, sizeof link, "/proc/self/fd/%d", fd);
    ssize_t n = readlink(link, out, PATH_MAX - 1);
    if (n <= 0) return 0;
    out[n] = '\0';
    return 1;
}

/* An absolute, symlink-free path for `path` relative to `dirfd`; the final
 * component need not exist. */
static int absolute(int dirfd, const char *path, char *out) {
    char joined[2 * PATH_MAX], base[PATH_MAX];
    if (path[0] == '/') {
        snprintf(joined, sizeof joined, "%s", path);
    } else {
        if (dirfd == AT_FDCWD) {
            if (!getcwd(base, sizeof base)) return 0;
        } else if (!fd_path(dirfd, base)) {
            return 0;
        }
        snprintf(joined, sizeof joined, "%s/%s", base, path);
    }
    char *slash = strrchr(joined, '/');
    if (!slash) return 0;
    char parent[PATH_MAX];
    *slash = '\0';
    if (!realpath(slash == joined ? "/" : joined, parent)) return 0;
    snprintf(out, PATH_MAX, "%s%s%s", parent,
             strcmp(parent, "/") == 0 ? "" : "/", slash + 1);
    return 1;
}

static void name_add(const char *path) {
    for (size_t i = 0; i < names_n; i++)
        if (strcmp(names[i], path) == 0) return;
    if (names_n == names_cap) {
        names_cap = names_cap ? names_cap * 2 : 256;
        names = realloc(names, names_cap * sizeof *names);
    }
    names[names_n++] = strdup(path);
}

static void name_drop(const char *path) {
    for (size_t i = 0; i < names_n; i++)
        if (strcmp(names[i], path) == 0) {
            free(names[i]);
            names[i] = names[--names_n];
            return;
        }
}

/* Directory `dir` was fsynced: every entry directly under it is durable. */
static void names_sync_dir(const char *dir) {
    size_t len = strlen(dir);
    for (size_t i = 0; i < names_n;) {
        const char *n = names[i];
        const char *slash = strrchr(n, '/');
        size_t parent_len = slash == n ? 1 : (size_t)(slash - n);
        if (parent_len == len && strncmp(n, dir, len) == 0) {
            free(names[i]);
            names[i] = names[--names_n];
        } else {
            i++;
        }
    }
}

static void data_add(dev_t dev, ino_t ino, const char *path) {
    for (size_t i = 0; i < dirty_n; i++)
        if (dirty[i].dev == dev && dirty[i].ino == ino) {
            if (path) {
                free(dirty[i].path);
                dirty[i].path = strdup(path);
            }
            return;
        }
    if (dirty_n == dirty_cap) {
        dirty_cap = dirty_cap ? dirty_cap * 2 : 256;
        dirty = realloc(dirty, dirty_cap * sizeof *dirty);
    }
    dirty[dirty_n++] = (Inode){dev, ino, strdup(path ? path : "")};
}

static void data_drop(dev_t dev, ino_t ino) {
    for (size_t i = 0; i < dirty_n; i++)
        if (dirty[i].dev == dev && dirty[i].ino == ino) {
            free(dirty[i].path);
            dirty[i] = dirty[--dirty_n];
            return;
        }
}

static void note_data(int fd) {
    if (busy || !root_len) return;
    busy = 1;
    struct stat st;
    char path[PATH_MAX];
    if (fstat(fd, &st) == 0 && S_ISREG(st.st_mode) && fd_path(fd, path) &&
        under_root(path)) {
        pthread_mutex_lock(&lock);
        data_add(st.st_dev, st.st_ino, path);
        pthread_mutex_unlock(&lock);
    }
    busy = 0;
}

static void note_synced(int fd, int data_only) {
    (void)data_only;
    if (busy || !root_len) return;
    busy = 1;
    struct stat st;
    char path[PATH_MAX];
    if (fstat(fd, &st) == 0) {
        pthread_mutex_lock(&lock);
        if (S_ISDIR(st.st_mode)) {
            sync_dirs++;
            if (fd_path(fd, path)) names_sync_dir(path);
        } else {
            sync_files++;
            data_drop(st.st_dev, st.st_ino);
        }
        pthread_mutex_unlock(&lock);
    }
    busy = 0;
}

static void note_name(int dirfd, const char *path) {
    if (busy || !root_len) return;
    busy = 1;
    char abs[PATH_MAX];
    if (absolute(dirfd, path, abs) && under_root(abs)) {
        pthread_mutex_lock(&lock);
        name_add(abs);
        pthread_mutex_unlock(&lock);
    }
    busy = 0;
}

static int existed(int dirfd, const char *path) {
    struct stat st;
    return fstatat(dirfd, path, &st, AT_SYMLINK_NOFOLLOW) == 0;
}

/* A rename moves an inode's name: the old name is gone, the new one is not
 * durable until its directory is synced; unsynced data follows the inode. */
static void note_rename(int olddirfd, const char *from, int newdirfd,
                        const char *to) {
    if (busy || !root_len) return;
    busy = 1;
    char a[PATH_MAX], b[PATH_MAX];
    struct stat st;
    if (absolute(olddirfd, from, a) && absolute(newdirfd, to, b)) {
        pthread_mutex_lock(&lock);
        name_drop(a);
        if (under_root(b)) {
            name_add(b);
            /* Only an inode already dirty follows its new name. */
            if (stat(b, &st) == 0)
                for (size_t i = 0; i < dirty_n; i++)
                    if (dirty[i].dev == st.st_dev && dirty[i].ino == st.st_ino) {
                        free(dirty[i].path);
                        dirty[i].path = strdup(b);
                    }
        }
        pthread_mutex_unlock(&lock);
    }
    busy = 0;
}

int open64(const char *path, int flags, ...) {
    REAL(int, open64, (const char *, int, ...));
    mode_t mode = 0;
    if (flags & (O_CREAT | O_TMPFILE)) {
        va_list ap;
        va_start(ap, flags);
        mode = va_arg(ap, mode_t);
        va_end(ap);
    }
    int create = (flags & O_CREAT) && !existed(AT_FDCWD, path);
    int fd = real_open64(path, flags, mode);
    if (fd >= 0) {
        if (create) note_name(AT_FDCWD, path);
        if (flags & (O_TRUNC)) note_data(fd);
    }
    return fd;
}

int open(const char *path, int flags, ...) {
    mode_t mode = 0;
    if (flags & (O_CREAT | O_TMPFILE)) {
        va_list ap;
        va_start(ap, flags);
        mode = va_arg(ap, mode_t);
        va_end(ap);
    }
    return open64(path, flags, mode);
}

int openat64(int dirfd, const char *path, int flags, ...) {
    REAL(int, openat64, (int, const char *, int, ...));
    mode_t mode = 0;
    if (flags & (O_CREAT | O_TMPFILE)) {
        va_list ap;
        va_start(ap, flags);
        mode = va_arg(ap, mode_t);
        va_end(ap);
    }
    int create = (flags & O_CREAT) && !existed(dirfd, path);
    int fd = real_openat64(dirfd, path, flags, mode);
    if (fd >= 0) {
        if (create) note_name(dirfd, path);
        if (flags & (O_TRUNC)) note_data(fd);
    }
    return fd;
}

int openat(int dirfd, const char *path, int flags, ...) {
    mode_t mode = 0;
    if (flags & (O_CREAT | O_TMPFILE)) {
        va_list ap;
        va_start(ap, flags);
        mode = va_arg(ap, mode_t);
        va_end(ap);
    }
    return openat64(dirfd, path, flags, mode);
}

int creat64(const char *path, mode_t mode) {
    return open64(path, O_CREAT | O_WRONLY | O_TRUNC, mode);
}
int creat(const char *path, mode_t mode) { return creat64(path, mode); }

ssize_t write(int fd, const void *buf, size_t n) {
    REAL(ssize_t, write, (int, const void *, size_t));
    ssize_t r = real_write(fd, buf, n);
    if (r > 0) note_data(fd);
    return r;
}
ssize_t pwrite64(int fd, const void *buf, size_t n, off_t off) {
    REAL(ssize_t, pwrite64, (int, const void *, size_t, off_t));
    ssize_t r = real_pwrite64(fd, buf, n, off);
    if (r > 0) note_data(fd);
    return r;
}
ssize_t pwrite(int fd, const void *buf, size_t n, off_t off) {
    return pwrite64(fd, buf, n, off);
}
ssize_t writev(int fd, const struct iovec *iov, int cnt) {
    REAL(ssize_t, writev, (int, const struct iovec *, int));
    ssize_t r = real_writev(fd, iov, cnt);
    if (r > 0) note_data(fd);
    return r;
}
ssize_t pwritev64(int fd, const struct iovec *iov, int cnt, off_t off) {
    REAL(ssize_t, pwritev64, (int, const struct iovec *, int, off_t));
    ssize_t r = real_pwritev64(fd, iov, cnt, off);
    if (r > 0) note_data(fd);
    return r;
}
ssize_t pwritev(int fd, const struct iovec *iov, int cnt, off_t off) {
    return pwritev64(fd, iov, cnt, off);
}
int ftruncate64(int fd, off_t len) {
    REAL(int, ftruncate64, (int, off_t));
    int r = real_ftruncate64(fd, len);
    if (r == 0) note_data(fd);
    return r;
}
int ftruncate(int fd, off_t len) { return ftruncate64(fd, len); }
ssize_t copy_file_range(int in, off_t *oi, int out, off_t *oo, size_t n,
                        unsigned int flags) {
    REAL(ssize_t, copy_file_range,
         (int, off_t *, int, off_t *, size_t, unsigned int));
    ssize_t r = real_copy_file_range(in, oi, out, oo, n, flags);
    if (r > 0) note_data(out);
    return r;
}
ssize_t sendfile64(int out, int in, off_t *off, size_t n) {
    REAL(ssize_t, sendfile64, (int, int, off_t *, size_t));
    ssize_t r = real_sendfile64(out, in, off, n);
    if (r > 0) note_data(out);
    return r;
}
ssize_t sendfile(int out, int in, off_t *off, size_t n) {
    return sendfile64(out, in, off, n);
}

int fsync(int fd) {
    REAL(int, fsync, (int));
    int r = real_fsync(fd);
    if (r == 0) note_synced(fd, 0);
    return r;
}
int fdatasync(int fd) {
    REAL(int, fdatasync, (int));
    int r = real_fdatasync(fd);
    if (r == 0) note_synced(fd, 1);
    return r;
}

int mkdir(const char *path, mode_t mode) {
    REAL(int, mkdir, (const char *, mode_t));
    int r = real_mkdir(path, mode);
    if (r == 0) note_name(AT_FDCWD, path);
    return r;
}
int mkdirat(int dirfd, const char *path, mode_t mode) {
    REAL(int, mkdirat, (int, const char *, mode_t));
    int r = real_mkdirat(dirfd, path, mode);
    if (r == 0) note_name(dirfd, path);
    return r;
}

int link(const char *from, const char *to) {
    REAL(int, link, (const char *, const char *));
    int r = real_link(from, to);
    if (r == 0) note_name(AT_FDCWD, to);
    return r;
}
int linkat(int fromfd, const char *from, int tofd, const char *to, int flags) {
    REAL(int, linkat, (int, const char *, int, const char *, int));
    int r = real_linkat(fromfd, from, tofd, to, flags);
    if (r == 0) note_name(tofd, to);
    return r;
}

int rename(const char *from, const char *to) {
    REAL(int, rename, (const char *, const char *));
    char a[PATH_MAX];
    int tracked = !busy && root_len && absolute(AT_FDCWD, from, a);
    int r = real_rename(from, to);
    if (r == 0 && tracked) note_rename(AT_FDCWD, from, AT_FDCWD, to);
    return r;
}
int renameat(int fromfd, const char *from, int tofd, const char *to) {
    REAL(int, renameat, (int, const char *, int, const char *));
    int r = real_renameat(fromfd, from, tofd, to);
    if (r == 0) note_rename(fromfd, from, tofd, to);
    return r;
}
int renameat2(int fromfd, const char *from, int tofd, const char *to,
              unsigned int flags) {
    REAL(int, renameat2, (int, const char *, int, const char *, unsigned int));
    int r = real_renameat2 ? real_renameat2(fromfd, from, tofd, to, flags)
                           : (int)syscall(SYS_renameat2, fromfd, from, tofd, to, flags);
    if (r == 0) note_rename(fromfd, from, tofd, to);
    return r;
}

__attribute__((constructor)) static void init(void) {
    const char *r = getenv("POWERCUT_ROOT");
    if (r && realpath(r, root)) root_len = strlen(root);
}

__attribute__((destructor)) static void report(void) {
    const char *out = getenv("POWERCUT_REPORT");
    const char *stats = getenv("POWERCUT_STATS");
    if (!out || !root_len) return;
    busy = 1;
    if (stats) {
        FILE *g = fopen(stats, "w");
        if (g) {
            fprintf(g, "files=%lu dirs=%lu\n", sync_files, sync_dirs);
            fclose(g);
        }
    }
    FILE *f = fopen(out, "w");
    if (!f) return;
    pthread_mutex_lock(&lock);
    for (size_t i = 0; i < dirty_n; i++) {
        struct stat st;
        if (stat(dirty[i].path, &st) == 0 && st.st_dev == dirty[i].dev &&
            st.st_ino == dirty[i].ino)
            fprintf(f, "DATA %s\n", dirty[i].path);
    }
    for (size_t i = 0; i < names_n; i++) {
        struct stat st;
        if (lstat(names[i], &st) == 0) fprintf(f, "NAME %s\n", names[i]);
    }
    pthread_mutex_unlock(&lock);
    fclose(f);
}
