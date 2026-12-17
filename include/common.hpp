#ifndef POSIX_IPC_CSV_PIPELINE_COMMON_HPP
#define POSIX_IPC_CSV_PIPELINE_COMMON_HPP

#include <cerrno>
#include <cstring>
#include <iostream>
#include <string>
#include <sys/stat.h>
#include <unistd.h>

const int EXIT_SUCCESS_CODE = 0;
const int EXIT_BAD_ARGS     = 10;
const int EXIT_IPC_FAIL     = 20;
const int EXIT_CHILD_DIED   = 30;
const int EXIT_IO_ERROR     = 40;
const int EXIT_SIGINT       = 130;
const int EXIT_SIGTERM      = 143;

const char *const FIFO_PATH_PREFIX = "/tmp/os_proj_fifo";
const char *const SHM_NAME_PREFIX  = "/os_proj_shm";
const char *const SEM_NAME_PREFIX  = "/os_proj_ready_sem";

const unsigned int CHUNK_SIZE      = 1024 * 64;
const unsigned int MAX_CHUNK_BYTES = 1024 * 1024 * 4;  // 4 MiB hard upper bound per chunk
const unsigned int EOF_CHUNK_ID    = 0xFFFFFFFFU;

const int MAX_CATEGORIES = 256;
const int CATEGORY_LEN   = 64;
const int MAX_QUEUE_SIZE = 256;

struct ChunkHeader {
    unsigned int chunk_id;
    unsigned int source_file_id;
    unsigned int byte_count;
};

struct SensorEntry {
    char   sensor_id[CATEGORY_LEN];
    double total_reading;
    long   record_count;
    long   anomaly_count;
};

struct SharedData {
    int         num_categories;
    long        total_records;
    SensorEntry categories[MAX_CATEGORIES];
};

inline int parse_positive_int(const char *s) {
    if (!s || *s == '\0') return -1;
    int res = 0;
    while (*s >= '0' && *s <= '9') {
        if (res > 1000000) return -1;
        res = res * 10 + (*s - '0');
        s++;
    }
    if (*s != '\0') return -1;
    return res;
}

inline void copy_arg(char *dst, size_t dst_size, const char *src) {
    if (dst_size == 0 || !src) return;
    std::strncpy(dst, src, dst_size - 1);
    dst[dst_size - 1] = '\0';
}

inline void my_perror(const char *msg) {
    std::cerr << msg << ": " << std::strerror(errno) << std::endl;
}

inline bool write_all(int fd, const void *buffer, size_t bytes) {
    const char *p = static_cast<const char *>(buffer);
    size_t written = 0;
    while (written < bytes) {
        ssize_t n = write(fd, p + written, bytes - written);
        if (n < 0) {
            if (errno == EINTR) continue;
            return false;
        }
        written += static_cast<size_t>(n);
    }
    return true;
}

inline bool ensure_dir_recursive(const std::string &path) {
    if (path.empty()) return false;
    std::string current;
    size_t start = 0;
    if (path[0] == '/') {
        current = "/";
        start = 1;
    }
    while (start <= path.size()) {
        size_t slash = path.find('/', start);
        std::string part = (slash == std::string::npos)
                               ? path.substr(start)
                               : path.substr(start, slash - start);
        if (!part.empty()) {
            if (!current.empty() && current[current.size() - 1] != '/') {
                current += "/";
            }
            current += part;
            if (mkdir(current.c_str(), 0755) < 0 && errno != EEXIST) {
                return false;
            }
        }
        if (slash == std::string::npos) break;
        start = slash + 1;
    }
    return true;
}

#endif  // POSIX_IPC_CSV_PIPELINE_COMMON_HPP
