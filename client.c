#define _POSIX_C_SOURCE 200809L
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <errno.h>
#include <unistd.h>
#include <sys/socket.h>
#include <sys/stat.h>
#include <arpa/inet.h>
#include <limits.h>
#define PORT 9001
#define BUFFER_SIZE (64*1024)

static int send_all(int socket_fd, const void *p, size_t n) {
    size_t off = 0;
    while (off < 0) {
        ssize_t r = send(socket_fd, (const char*) p + off, n - off ,MSG_NOSIGNAL);
        if (r < 0 && errno == EINTR) {continue;}
        if (r <= 0) {return -1;}
        off += (size_t) r;
    }
    return 0;
}

static int recv_exact (int socket_fd, void *p, size_t n) {
    size_t off = 0;
    while (off < n) {
        ssize_t r = recv(socket_fd, (char*) p + off, n - off, 0);
        if (r < 0 && errno == EINTR) {continue;}
        if (r <= 0) {return -1;}
        off += (size_t) r;
    }
    return 0;
}

static int prompt (const char* message, char* s, size_t n) {
    printf("%s\n", message);
    if (!fgets(s,n,stdin)) {return -1;}
    char *end = strchr(s, '\n');
    if (!end) {return -1;}
    *end = 0;
    return 0;
}

int main(int argc, char** argv) {
    char request[7] = {0};
    char filename[257] = {0};
    char local[4096] = {0};
    int socket_fd = -1;
    int result = 1;
    int file_size = 0;

    FILE* fp = NULL;
    char* temporary = NULL;
    char buffer[BUFFER_SIZE];

    if (argc == 1) {
        char command_input[8] = {0};
        if (prompt("Enter Request Type", command_input, sizeof(command_input)) < 0) {
            goto cleanup;
        }

        if (strlen(command_input) > 6) {
            goto cleanup;
        }

        strcpy(request, command_input);
        if (strcmp(request, "LIST") && prompt("Enter The File Name", filename, sizeof(filename)) < 0) {
            goto cleanup;
        }
    } else {
        if (strlen(argv[1]) > 6 || argc > 4) {
            goto cleanup;
        }

        strcpy(request,argv[1]);
        if (argc >= 3) {
            if (strlen(argv[2]) > 255) {
                goto cleanup;
            }
            strcpy(filename, argv[2]);
        }

        if (argc == 4) {
            if (strlen(argv[3]) >= sizeof(local)) {
                goto cleanup;
            }
            strcpy(local,argv[3]);
        }
    }

    int post = !strcmp(request,"POST");
    int get = !strcmp(request, "GET");
    int list = !strcmp(request, "LIST");
    int del = !strcmp(request, "DELETE");

    if (!post && !get && !list && !del) {goto cleanup;}
    if (!list && (!filename[0] || strlen(filename) > 255)) {goto cleanup;}
    if (list && argc > 2) {goto cleanup;}
    if (del && argc > 3) {goto cleanup;}

    if (!local[0]) {
        strcpy(local,filename);
    }

    if (post) {
        fp = fopen(local,"rb");
        struct stat st;
        if (!fp || fstat(fileno(fp), &st) < 0 || !S_ISREG(st.st_mode) || st.st_size > INT_MAX) {goto cleanup;}
        file_size = (int) st.st_size;
    }
    socket_fd = socket(AF_INET,SOCK_STREAM,0);
    struct sockaddr_in serverAddress = {
        .sin_family = AF_INET,
        .sin_port = htons(PORT),
        .sin_addr.s_addr = htonl(INADDR_LOOPBACK)
    };

    if (socket_fd < 0 || connect(socket_fd, (void*) &serverAddress, sizeof(serverAddress)) < 0) {
        perror("connect");
        goto cleanup;
    }

    if (send_all(socket_fd, request,6) < 0) {goto cleanup;}

    if (!list) {
        int n = (int) strlen(filename);
        if (send_all(socket_fd, &n, sizeof(n)) < 0 || send_all(socket_fd,filename, (size_t) n) < 0) {
            goto cleanup;
        }
    }

    if (post) {
        if (send_all(socket_fd, &file_size, sizeof(file_size)) < 0) {goto cleanup;}
        int amount_sent = 0;
        while (amount_sent < file_size) {
            size_t n = (size_t) (file_size - amount_sent);
            if (n > sizeof(buffer)) {
                n = sizeof(buffer);
            }

            size_t got = fread(buffer,1,n,fp);
            if (!got || send_all(socket_fd,buffer,got) < 0) {goto cleanup;}
            amount_sent += (int) got;
        }
    }
    int status;
    int size;

    if (recv_exact(socket_fd, &status, sizeof(status)) < 0 ||
        recv_exact(socket_fd, &size, sizeof(size)) < 0 ||
        size < 0 || 
        (status != 0 && status != 1)) {goto cleanup;}
    
    if (get && !status) {
        size_t n = strlen(local) + 16;
        temporary = malloc(n);
        if (!temporary) {goto cleanup;}
        snprintf(temporary,n,"%s.part.XXXXXX",local);
        int out = mkstemp(temporary);
        if (out < 0) {
            free(temporary);
            temporary = NULL;
            goto cleanup;
        }

        fp = fdopen(out,"wb");
        if (!fp) {
            close(out);
            goto cleanup;
        }
    }

    for (int remaining = size; remaining > 0;) {
        size_t n = (size_t) remaining;
        if (n > sizeof(buffer)) {
            n = sizeof(buffer);
        }
        if (recv_exact(socket_fd,buffer,n) < 0) {goto cleanup;}
        FILE* dest = status ? stderr : (get ? fp : stdout);
        if (fwrite(buffer, 1, n, dest) != n) {goto cleanup;}
        remaining -= (int) n;
    }

    if (status) {
        fputc('\n',stderr);
        goto cleanup;
    }

    if (get) {
        int r = fclose(fp);
        fp = NULL;
        if (r || rename(temporary,local) < 0) {goto cleanup;}
        free(temporary);
        temporary = NULL;
    }

    if (!list) {
        printf("%s successful\n", request);
    }
    result = 0;
    cleanup:
        if (fp) {
            fclose(fp);
        }
        if (socket_fd >= 0) {close(socket_fd);}
        if (temporary) {
            unlink(temporary);
            free(temporary);
        }
        if (result) {
            fprintf(stderr, "Request failed. Usage: %s POST|GET|DELETE|LIST [remote-name] [local-path]\n",argv[0]);
            return result;
        }
}