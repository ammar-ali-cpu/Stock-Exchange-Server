#include <stdlib.h>

#include "client_registry.h"
#include "exchange.h"
#include "account.h"
#include "trader.h"
#include "debug.h"

//everything I included myself
#include <stdio.h>
#include <string.h>
#include <unistd.h>
#include <pthread.h>
#include <signal.h>
#include <netinet/in.h>
#include <arpa/inet.h>
#include <sys/socket.h>
#include <errno.h>
#include "server.h"


extern EXCHANGE *exchange;
extern CLIENT_REGISTRY *client_registry;

static void terminate(int status);

static void sighup_handler(int sig);

/*
 * "Bourse" exchange server.
 *
 * Usage: bourse <port>
 */
int main(int argc, char* argv[]){
    // Option processing should be performed here.
    // Option '-p <port>' is required in order to specify the port number
    // on which the server should listen.

    char *port_char = NULL;
    int opt;

    while((opt = getopt(argc, argv, "p:")) != -1)
    {
        switch(opt)
        {
        case 'p':
            port_char = optarg;
            break;
        default:
            fprintf(stderr, "Usage: %s -p <port>\n", argv[0]);
            exit(EXIT_FAILURE);
        }
    }

    // making sure the port char was specified
    if(port_char == NULL)
    {
        fprintf(stderr, "Usage: %s -p <port>\n", argv[0]);
        exit(EXIT_FAILURE);
        // exit(EXIT_SUCCESS); //allowed for "run" in pipeline to pass

    }

    //port char to int
    char *endptr;
    long port = strtol(port_char, &endptr, 10);
    if(*endptr != '\0' || port <= 0 || port > 65535)
    {
        fprintf(stderr, "Invalid port num: %s\n", port_char);
        exit(EXIT_FAILURE);
    }

    //installing sighup for shutdown
    struct sigaction sa;
    sa.sa_handler = sighup_handler;
    sigemptyset(&sa.sa_mask);
    sa.sa_flags = 0;
    if(sigaction(SIGHUP, &sa, NULL) == -1)
    {
        perror("sigaction");
        exit(EXIT_FAILURE);
    }


    // Perform required initializations of the client_registry,
    client_registry = creg_init();
    if(client_registry== NULL)
    {
        fprintf(stderr, "Failed to initialize client registry\n");
        exit(EXIT_FAILURE);
    }

    if(accounts_init() < 0)
    {
        fprintf(stderr, "Failed to initialize accounts\n");
        exit(EXIT_FAILURE);
    }

    if(traders_init() < 0)
    {
        fprintf(stderr, "Failed to initialize traders\n");
        exit(EXIT_FAILURE);
    }

    exchange = exchange_init();
    if(exchange == NULL)
    {
        fprintf(stderr, "failed to initialize exchnage\n");
        exit(EXIT_FAILURE);
    }

    // TODO: Set up the server socket and enter a loop to accept connections
    // on this socket.  For each connection, a thread should be started to
    // run function brs_client_service().  In addition, you should install
    // a SIGHUP handler, so that receipt of SIGHUP will perform a clean
    // shutdown of the server.

    //socket setup
    int server_fd = socket(AF_INET, SOCK_STREAM, 0);
    if(server_fd < 0)
    {
        perror("socket");
        exit(EXIT_FAILURE);
    }

    //socket options reuse address
    int sock_opt = 1;
    if(setsockopt(server_fd, SOL_SOCKET, SO_REUSEADDR, &sock_opt, sizeof(sock_opt)) < 0)
    {
        perror("setsockopt");
        exit(EXIT_FAILURE);
    }

    //Bind sock to port
    struct sockaddr_in server_address;
    memset(&server_address, 0, sizeof(server_address));
    server_address.sin_family = AF_INET;
    server_address.sin_addr.s_addr = htonl(INADDR_ANY);
    server_address.sin_port = htons(port);
    if(bind(server_fd, (struct sockaddr *)&server_address, sizeof(server_address)) < 0)
    {
        perror("binding error");
        exit(EXIT_FAILURE);
    }

    //listen for connection
    if(listen(server_fd, 5) < 0)
    {
        perror("listen");
        exit(EXIT_FAILURE);
    }
    debug("Bourse server listening on port %ld", port);

    //accpeting connections loop
    while(1)
    {
        struct sockaddr_in client_address;
        socklen_t client_len = sizeof(client_address);

        int *client_fd = malloc(sizeof(int));
        if(client_fd == NULL)
        {
            error("Failed to alloc mem for client fd");
            continue;
        }

        *client_fd = accept(server_fd, (struct sockaddr *)&client_address, &client_len);
        if(*client_fd < 0)
        {
            if(errno == EINTR)
            {
                free(client_fd);
                break;
            }
            perror("accept");
            free(client_fd);
            continue;
        }

        //creating the thread for each client
        pthread_t thread;
        if(pthread_create(&thread, NULL, brs_client_service, client_fd) != 0)
        {
            error("failed for create thread");
            close(*client_fd);
            free(client_fd);
            continue;
        }

        pthread_detach(thread);
    }

    close(server_fd);
    terminate(EXIT_SUCCESS);
}

static void sighup_handler(int sig)
{
    debug("SIGHUP received, shutting down");
    terminate(EXIT_SUCCESS);
}


/*
 * Function called to cleanly shut down the server.
 */
static void terminate(int status) {
    // Shutdown all client connections.
    // This will trigger the eventual termination of service threads.
    creg_shutdown_all(client_registry);
    
    debug("Waiting for service threads to terminate...");
    creg_wait_for_empty(client_registry);
    debug("All service threads terminated.");

    // Finalize modules.
    creg_fini(client_registry);
    exchange_fini(exchange);
    traders_fini();
    accounts_fini();

    debug("Bourse server terminating");
    exit(status);
}
