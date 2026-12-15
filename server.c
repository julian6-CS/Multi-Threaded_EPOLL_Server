#define _GNU_SOURCE
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <errno.h>
#include <unistd.h>
#include <fcntl.h>
#include <signal.h>
#include <pthread.h>
#include <sys/socket.h>
#include <sys/epoll.h>
#include <sys/stat.h>
#include <netinet/in.h>
#include <dirent.h>
#include <limits.h>
#include <stdint.h>
#include "vector.c"

#define PORT 9001
#define MAX_CLIENT_INTAKE 1000
#define BUFFER_SIZE 1024
#define WORKERS 4
#define LIST_LIMIT (1024 * 1024)

enum {
    COMMAND, NAME_SIZE, NAME, FILE_SIZE, READY, UPLOAD, DOWNLOAD, RESPONSE
};

enum {
    GET_FLAG=14, POST_FLAG=24, DELETE_FLAG=34, LIST_FLAG=44, ERROR_FLAG=54
};

typedef struct client_tracker {
    int cl_fd;
    int request_type;
    int status;
    int amount_written;
    int amount_promise;
    int name_length;
    int file_fd;
    int buffer_progress;
    int buffer_size;
    char name[256];
    char buffer[BUFFER_SIZE];
    char temporary[64];
    char *listing;
} client_tracker;

static int socket_fd = -1;
static int epoll_fd = -1;
static int storage_fd = -1;
static int current_server_clients = 0;

static volatile sig_atomic_t server_status_flag;

static Vector work_queue;
static Vector current_clients;
static Vector current_files;

static pthread_mutex_t work_queue_mutex = PTHREAD_MUTEX_INITIALIZER;
static pthread_cond_t work_ready = PTHREAD_COND_INITIALIZER;

static pthread_mutex_t client_mutex = PTHREAD_MUTEX_INITIALIZER;
static pthread_mutex_t file_list_mutex = PTHREAD_MUTEX_INITIALIZER;

static int shutdown_workers;

static void server_closeout(int sig) {
    (void) sig;
    server_status_flag = 1;
}

static void close_out_connection(client_tracker *current_tracker) {
    pthread_mutex_lock(&client_mutex);

    for (size_t i = 0; i < vector_size(&current_clients); i++) {
        if (vector_get(&current_clients, i) == current_tracker) {
            vector_remove(&current_clients,i);
            current_server_clients--;
            break;
        }
    }
    
    epoll_ctl(epoll_fd, EPOLL_CTL_DEL, current_tracker->cl_fd,NULL);
    close(current_tracker->cl_fd);
    pthread_mutex_unlock(&client_mutex);

    if (current_tracker->file_fd >= 0) {close(current_tracker->file_fd);}

    if (current_tracker->temporary[0]) {unlinkat (storage_fd, current_tracker->temporary,0);}

    free(current_tracker->listing);
    free(current_tracker);
}

static int receive_field(client_tracker *current_tracker, void *dst, int size) {

    while (current_tracker->buffer_progress < size) {
        ssize_t n = recv(current_tracker->cl_fd, (char*) dst + current_tracker->buffer_progress, (size_t) (size-current_tracker->buffer_progress),0);

        if (n > 0) {current_tracker->buffer_progress += (int) n ;}

        else if (n == 0) {return -1;}
        else if (errno == EINTR) {continue;}
        else if (errno == EAGAIN || errno == EWOULDBLOCK) {return 0;}
        else {return -1;}
    }
    current_tracker->buffer_progress = 0;
    return 1;
} // 1 is complete, -1 is disconnection/error, 0 is would block

static int buffer_sender(client_tracker* current_tracker) {
    while (current_tracker->buffer_progress < current_tracker->buffer_size) {
        ssize_t n = send (current_tracker->cl_fd, current_tracker->buffer + current_tracker->buffer_progress, (size_t) (current_tracker->buffer_size - current_tracker->buffer_progress), MSG_NOSIGNAL);

        if (n > 0) {current_tracker -> buffer_progress += (int) n;}
        else if (n < 0 && errno == EINTR) {continue;}
        else if (n < 0 && (errno == EAGAIN || errno == EWOULDBLOCK)) {return 0;}
        else {return -1;}
    }

    current_tracker->buffer_progress = 0;
    current_tracker->buffer_size = 0;
    return 1;
}

static void response(client_tracker *current_tracker, int status, int size) {
    current_tracker->amount_written = 0;
    current_tracker->amount_promise = size;
    memcpy(current_tracker->buffer, &status, sizeof(int));
    memcpy(current_tracker->buffer+sizeof(int), &size, sizeof(int));
    current_tracker->buffer_size = 2 * sizeof(int);
    current_tracker->buffer_progress = 0;
    current_tracker->status = RESPONSE;
}

static void error_response(client_tracker* current_tracker, const char *message) {
    free(current_tracker->listing);
    current_tracker->listing = strdup(message);
    response(current_tracker, 1, current_tracker->listing ? (int) strlen(current_tracker->listing) : 0);
}

static int valid_name(client_tracker *current_tracker) {
    return current_tracker->name_length > 0 && 
    current_tracker->name_length <= 255 &&
    strlen(current_tracker->name) == (size_t) current_tracker->name_length &&
    current_tracker->name[0] != '.'&&
    !strchr(current_tracker->name,'/') &&
    !strchr(current_tracker->name,'\n') && 
    !strchr(current_tracker->name,'\r');
}

// FILE LOGIC

static size_t find_file(const char* name) {
    for ( size_t i = 0; i < vector_size(&current_files); i++) {
        if (!strcmp(vector_get(&current_files,i),name)) {return i;}
    }
    return SIZE_MAX;
}

static int load_files(void) {
    int fd = openat(storage_fd, ".", O_RDONLY | O_DIRECTORY | O_CLOEXEC);
    DIR *d = fd < 0 ? NULL : fdopendir(fd);
    if (!d) {
        if (fd >= 0) {close(fd);}
        return -1;
    }

    int result = 0;
    
    for(;;) {
        errno = 0;
        struct dirent *e = readdir(d);
        if (!e) {if (errno) {result=-1;} break;}
        if (e->d_name[0] == '.' || strchr(e->d_name, '\n') || strchr(e->d_name, '\r')) {continue;}

        struct stat st;
        if (fstatat(storage_fd, e->d_name, &st, AT_SYMLINK_NOFOLLOW) < 0 || !S_ISREG(st.st_mode)) {continue;}

        char *name = strdup(e->d_name);
        if (!name || !vector_pushback(&current_files,name)) {free(name); result = -1; break;}
    }
    closedir(d);
    return result;
}

static void list_request_reacher(client_tracker* current_tracker) {
    size_t total = 0;
    size_t used = 0;
    pthread_mutex_lock(&file_list_mutex);
    for (size_t i = 0; i < vector_size(&current_files); i++) {
        size_t n = strlen(vector_get(&current_files, i)) + 1;
        if ( n > LIST_LIMIT - total) {
            pthread_mutex_unlock(&file_list_mutex);
            error_response(current_tracker, "Listing Too Large");
            return;
        }
        total += n;
    }
    current_tracker->listing = malloc(total ? total : 1);

    if (current_tracker->listing) {
        for (size_t i = 0; i < vector_size(&current_files); i++) {
            const char* name = vector_get(&current_files,i);
            size_t n = strlen(name);
            memcpy(current_tracker->listing+used,name,n);
            used += n;
            current_tracker->listing[used++] = '\n';
        }
    }
    pthread_mutex_unlock(&file_list_mutex);

    if (!current_tracker->listing) {
        error_response(current_tracker, "Out Of Memory");
    } else {
        response(current_tracker,0,(int) used);
    }
}

static void get_request_reacher(client_tracker* current_tracker) {
    pthread_mutex_lock(&file_list_mutex);
    if (find_file(current_tracker->name) != SIZE_MAX) {
        current_tracker->file_fd = openat(storage_fd, current_tracker->name, O_RDONLY | O_NOFOLLOW | O_NONBLOCK | O_CLOEXEC);
    }
    pthread_mutex_unlock(&file_list_mutex);

    struct stat st;
    if (current_tracker->file_fd < 0 || fstat(current_tracker->file_fd, &st) < 0 || !S_ISREG(st.st_mode) || st.st_size > INT_MAX) {
        error_response(current_tracker, "File Unnavailable");
        return;
    }
    response(current_tracker,0, (int) st.st_size);
}

static void delete_request_reacher(client_tracker* current_tracker) {
    pthread_mutex_lock(&file_list_mutex);
    size_t i = find_file(current_tracker -> name);

    int ok = i != SIZE_MAX && unlinkat(storage_fd,current_tracker->name,0) == 0;
    if (ok) {free(vector_remove(&current_files, i));}

    pthread_mutex_unlock(&file_list_mutex);
    if (!ok) {
        error_response(current_tracker, "Cannot Delete File");
    } else {
        response(current_tracker,0,0);
    }
}

static int commit_upload(client_tracker* current_tracker) {
    pthread_mutex_lock(&file_list_mutex);
    int added = 0;
    int ok = 1;

    if (find_file(current_tracker->name) == SIZE_MAX) {
        char *name = strdup(current_tracker->name);
        if (!name || !vector_pushback(&current_files, name)) {free(name); ok = 0;}
        else {added = 1;}
    }

    if (ok && renameat(storage_fd, current_tracker->temporary, storage_fd, current_tracker->name) < 0) {ok = 0;}
    if (!ok && added) {free(vector_remove(&current_files, vector_size(&current_files) - 1));}

    pthread_mutex_unlock(&file_list_mutex);
    return ok;
}

static int buffer_receiver(client_tracker* current_tracker) {
    int left = current_tracker -> amount_promise - current_tracker->amount_written;

    for (;;) {
        ssize_t n = recv(current_tracker->cl_fd, current_tracker->buffer, left < BUFFER_SIZE ? (size_t) left : BUFFER_SIZE, 0);

        if (n > 0) {current_tracker->buffer_size = (int) n; return 1;}
        if (n == 0) {return -1;}
        if (errno == EINTR) {continue;}
        return (errno == EAGAIN || errno == EWOULDBLOCK) ? 0: -1;
    }
}

static int read_into_file(client_tracker* current_tracker) {
    for (int chunks = 0; current_tracker->amount_written < current_tracker->amount_promise; chunks++) {
        if (chunks == 64) {return 0;}

        int r = buffer_receiver(current_tracker);
        if (r <= 0) {return r;}

        while (current_tracker->buffer_progress < current_tracker->buffer_size) {
            ssize_t w = write(current_tracker->file_fd, 
                current_tracker->buffer + current_tracker->buffer_progress,
                (size_t) (current_tracker->buffer_size - current_tracker->buffer_progress));

            if (w < 0 && errno == EINTR) {continue;}
            if (w <= 0) {return -1;}
            current_tracker->buffer_progress += (int) w;
            current_tracker->amount_written += (int) w;
        }
        current_tracker->buffer_progress = 0;
        current_tracker->buffer_size = 0;
    }

    int r = close(current_tracker->file_fd);
    current_tracker->file_fd = -1;
    if (r < 0 || !commit_upload(current_tracker)) {
        error_response(current_tracker, "Cannot Commit Upload");
        return 1;
    }

    current_tracker->temporary[0] = 0;
    response(current_tracker,0,0);
    return 1;
}

// REQUEST PARSING LOGIC

static int name_size_request(client_tracker* current_tracker) {
    int result = receive_field(current_tracker, current_tracker->buffer, sizeof(int));

    if (result != 1) {return result;}

    memcpy(&current_tracker->name_length, current_tracker->buffer, sizeof(int));
    return 1;
}

static int name_request(client_tracker* current_tracker) {
    return receive_field(current_tracker, current_tracker->name, current_tracker->name_length);
}

static int file_size_request(client_tracker* current_tracker) {
    int result = receive_field(current_tracker, current_tracker->buffer, sizeof(int));
    if (result != 1) {return result;}
    memcpy(&current_tracker->amount_promise,current_tracker->buffer,sizeof(int));
    return 1;
}

static int parse_request_type (client_tracker* current_tracker) {
    int result = receive_field(current_tracker, current_tracker->buffer,6);

    if (result != 1) {return result;}
    
    if (!memcmp(current_tracker->buffer, "POST\0\0", 6)) {current_tracker->request_type = POST_FLAG;}
    else if (!memcmp(current_tracker->buffer, "GET\0\0\0", 6)) {current_tracker->request_type = GET_FLAG;}
    else if (!memcmp(current_tracker->buffer, "DELETE", 6)) {current_tracker->request_type = DELETE_FLAG;}
    else if (!memcmp(current_tracker->buffer, "LIST\0\0", 6)) {current_tracker->request_type = LIST_FLAG;}
    else {current_tracker->request_type = ERROR_FLAG;}
    return 1;
}

static int parse_request(client_tracker *current_tracker) {
    int result;
    while (1) {
        switch (current_tracker->status) {
            case COMMAND:
                result = parse_request_type(current_tracker);
                if (result != 1) {return result;}
                if (current_tracker->request_type == LIST_FLAG || current_tracker->request_type == ERROR_FLAG) {
                    current_tracker->status = READY;
                    return 1;
                }
                current_tracker->status = NAME_SIZE;
                break;
            
            case NAME_SIZE:
                result = name_size_request(current_tracker);
                if (result != 1) {return result;}
                if (current_tracker->name_length < 1 || current_tracker->name_length > 255) {goto invalid;}
                current_tracker->status = NAME;
                break;
            
            case NAME:
                result = name_request(current_tracker);
                if (result != 1) {return result;}
                if (!valid_name(current_tracker)) {goto invalid;}
                if (current_tracker->request_type != POST_FLAG) {
                    current_tracker->status = READY;
                    return 1;
                }
                current_tracker->status = FILE_SIZE;
                break;
            case FILE_SIZE:
                result = file_size_request(current_tracker);
                if (result != 1) {return result;}
                if (current_tracker->amount_promise < 0) {goto invalid;}
                current_tracker->status = READY;
                return 1;
            default:
                return -1;
        }
    }
    invalid:
        current_tracker->request_type = ERROR_FLAG;
        current_tracker->status = READY;
        return 1;
}

static void post_request_reacher(client_tracker* current_tracker) {
    char path[] = "server_files/.upload-XXXXXX";
    current_tracker->file_fd = mkostemp(path,O_CLOEXEC);
    if (current_tracker->file_fd < 0) {
        error_response(current_tracker, "Cannot Create Upload");
        return;
    }
    strcpy(current_tracker->temporary,strchr(path,'/') + 1);
    current_tracker->status = UPLOAD;
}

// WORKER POOL STARTING, WORKER OWNS THE TRACKER UNTIL REARM OR CLOSING

static int handle_client(client_tracker* current_tracker){
    for (int chunks = 0;; chunks++) {
        int r;
        switch (current_tracker->status) {

            case READY:
                if (current_tracker->request_type == LIST_FLAG) {list_request_reacher(current_tracker);}
                else if (current_tracker->request_type == ERROR_FLAG) {error_response(current_tracker, "Invalid Request");}
                else if (current_tracker->request_type == POST_FLAG) {post_request_reacher(current_tracker);}
                else if (current_tracker->request_type == GET_FLAG) {get_request_reacher(current_tracker);}
                else if (current_tracker->request_type == DELETE_FLAG) {delete_request_reacher(current_tracker);}
                break;
            
            
            case UPLOAD:
                r=read_into_file(current_tracker);
                if (r <= 0) {return r;}
                break;
            
            case RESPONSE:
                r = buffer_sender(current_tracker);
                if (r <= 0) {return r;}

                if (current_tracker->amount_promise == 0) {return 1;}
                current_tracker->status = DOWNLOAD;
                break;

            case DOWNLOAD:
                if (chunks >= 64) {return 0;}

                if (current_tracker->buffer_size) {
                    int sent = current_tracker->buffer_size;
                    r = buffer_sender(current_tracker);
                    if (r <= 0) {return r;}
                    current_tracker->amount_written += sent;
                }

                if (current_tracker->amount_written == current_tracker->amount_promise) {return 1;}

                    // 
                    int left = current_tracker->amount_promise - current_tracker->amount_written;
                    int n = left < BUFFER_SIZE ? left : BUFFER_SIZE;

                    if (current_tracker->listing) {
                        memcpy(current_tracker->buffer,current_tracker->listing + current_tracker->amount_written,(size_t) n);
                    } else {
                        ssize_t received = read(current_tracker->file_fd, current_tracker->buffer, (size_t) n);
                        if (received < 0 && errno==EINTR) {break;}
                        if (received <= 0) {return -1;}
                        n = (int) received;
                    }
                    current_tracker->buffer_size = n;
                    //
                break;
                
                default:
                    return -1;
        }
    }
}

static void* server_thread_area(void* arg) {
    (void) arg;

    for (;;) {
        pthread_mutex_lock(&work_queue_mutex);

        while(!vector_size(&work_queue) && !shutdown_workers) {pthread_cond_wait(&work_ready,&work_queue_mutex);}

        if (shutdown_workers) {
            pthread_mutex_unlock(&work_queue_mutex);
            return NULL;
        }

        client_tracker *current_tracker = pop_front(&work_queue);
        pthread_mutex_unlock(&work_queue_mutex);
        int r = handle_client(current_tracker);

        if (r != 0) {
            close_out_connection(current_tracker);
            continue;
        }

        struct epoll_event ev = {
            .events = EPOLLONESHOT | ((current_tracker->status == RESPONSE || current_tracker->status == DOWNLOAD) ? EPOLLOUT : EPOLLIN), 
            .data.ptr = current_tracker
        };

        pthread_mutex_lock(&work_queue_mutex);
        int rearmed = epoll_ctl(epoll_fd, EPOLL_CTL_MOD, current_tracker->cl_fd, &ev);
        pthread_mutex_unlock(&work_queue_mutex);
        if (rearmed < 0) {close_out_connection(current_tracker);}
    }
}

static void handle_intake(void) {
    for (int accepted = 0; accepted < 128; accepted++) {
        int fd = accept4(socket_fd,NULL,NULL,SOCK_NONBLOCK | SOCK_CLOEXEC);

        if (fd < 0) {
            if (errno == EINTR) {continue;}
            return;
        }

        pthread_mutex_lock(&client_mutex);

        if (current_server_clients >= MAX_CLIENT_INTAKE) {
            pthread_mutex_unlock(&client_mutex);
            close(fd);
            continue;
        }

        client_tracker* current_tracker = calloc(1,sizeof(client_tracker));

        if (!current_tracker) {
            pthread_mutex_unlock(&client_mutex);
            close(fd);
            continue;
        }

        current_tracker->cl_fd = fd;
        current_tracker->file_fd = -1;

        if (!vector_pushback(&current_clients,current_tracker)) {
            free(current_tracker);
            close(fd);
            pthread_mutex_unlock(&client_mutex);
            continue;
        }
        
        current_server_clients++;
        pthread_mutex_unlock(&client_mutex);

        struct epoll_event ev = {
            .events = EPOLLIN | EPOLLONESHOT,
            .data.ptr = current_tracker
        };

        if (epoll_ctl(epoll_fd, EPOLL_CTL_ADD,fd,&ev) < 0) {
            close_out_connection(current_tracker);
        }
    }
}

int main (void) {
    int result = 1;

    pthread_t threads[WORKERS];
    size_t started = 0;
    
    struct sigaction sa = {.sa_handler = server_closeout};
    sigemptyset(&sa.sa_mask);
    sigaction(SIGINT, &sa,NULL);
    sigaction(SIGTERM, &sa,NULL);

    if (mkdir("server_files",0700) < 0 && errno != EEXIST) {
        perror("mkdir failed");
        return 1;
    }
    storage_fd = open("server_files",O_RDONLY | O_DIRECTORY | O_NOFOLLOW | O_CLOEXEC);
    if (storage_fd < 0 || 
        !vector_init(&work_queue, MAX_CLIENT_INTAKE) || 
        !vector_init(&current_clients,MAX_CLIENT_INTAKE) ||
        !vector_init(&current_files, 128) ||
        load_files() < 0
        ) {goto cleanup;}
    
    socket_fd = socket(AF_INET, SOCK_STREAM | SOCK_NONBLOCK | SOCK_CLOEXEC, 0);
    epoll_fd = epoll_create1(EPOLL_CLOEXEC);
    if (socket_fd < 0 || epoll_fd < 0) {
        goto cleanup;
    }

    int yes = 1;
    setsockopt(socket_fd,SOL_SOCKET,SO_REUSEADDR, &yes, sizeof(yes));
    struct sockaddr_in address = {
        .sin_family = AF_INET,
        .sin_port = htons(PORT),
        .sin_addr.s_addr = htonl(INADDR_LOOPBACK)
    };
    if (bind(socket_fd, (void*) &address, sizeof(address)) < 0 || listen(socket_fd,MAX_CLIENT_INTAKE) < 0) {
        perror("bind/listen");
        goto cleanup;
    }
    struct epoll_event listener = {
        .events = EPOLLIN,
        .data.ptr = NULL
    };
    if (epoll_ctl(epoll_fd, EPOLL_CTL_ADD, socket_fd, &listener) < 0) {goto cleanup;}

    sigset_t signals;
    sigemptyset(&signals);
    sigaddset(&signals,SIGINT);
    sigaddset(&signals,SIGTERM);

    pthread_sigmask(SIG_BLOCK, &signals, NULL);
    for (; started < WORKERS; started++) {
        if (pthread_create(&threads[started], NULL, server_thread_area,NULL) != 0) {
            goto cleanup;
        }   
    }
    pthread_sigmask(SIG_UNBLOCK,&signals,NULL);
    printf("Server listening on 127.0.0.1:%d\n",PORT);
    fflush(stdout);
    result=0;

    while(!server_status_flag) {
        struct epoll_event events[128];
        int n=epoll_wait(epoll_fd,events,128,250);
        if(n<0) {
            if(errno==EINTR)continue;
            result=1;
            break;
        }
        for(int i=0;i<n;i++) {
            client_tracker *current_tracker=events[i].data.ptr;
            if(!current_tracker) {
                handle_intake();
                continue;
            }
            pthread_mutex_lock(&work_queue_mutex);
            int parsing=current_tracker->status<READY;
            pthread_mutex_unlock(&work_queue_mutex);
            if(parsing) {
                int r=parse_request(current_tracker);
                if(r<0) { close_out_connection(current_tracker); continue; }
                if(r==0) {
                    struct epoll_event ev={.events=EPOLLIN|EPOLLONESHOT,.data.ptr=current_tracker};
                    if(epoll_ctl(epoll_fd,EPOLL_CTL_MOD,current_tracker->cl_fd,&ev)<0)close_out_connection(current_tracker);
                    continue;
                }
            }
            pthread_mutex_lock(&work_queue_mutex);
            int ok=vector_pushback(&work_queue,current_tracker);
            if(ok)pthread_cond_signal(&work_ready);
            pthread_mutex_unlock(&work_queue_mutex);
            if(!ok)close_out_connection(current_tracker);
        }
    }
    cleanup: 
        if(socket_fd >= 0) {close(socket_fd);}
        pthread_mutex_lock(&work_queue_mutex);
        shutdown_workers=1;
        pthread_cond_broadcast(&work_ready);
        pthread_mutex_unlock(&work_queue_mutex);
        for(size_t i=0;i < started;i++) {pthread_join(threads[i],NULL);}
        while(vector_size(&work_queue)){pop_front(&work_queue);}
        while(vector_size(&current_clients)){close_out_connection(vector_get(&current_clients,0));}
        vector_destroy(&current_clients);
        vector_destroy(&current_files);
        vector_destroy(&work_queue);
        if (epoll_fd >= 0) {close(epoll_fd);}
        if (storage_fd >= 0) {close(storage_fd);}
        return result;
}