#include <stdlib.h>
#include <pthread.h>
#include <semaphore.h>
#include <unistd.h>
#include <sys/socket.h>

#include "client_registry.h"
#include "debug.h"


struct client_registry
{
	int fds[FD_SETSIZE];
	int count;
	pthread_mutex_t mutex;
	sem_t semaphore;
};

CLIENT_REGISTRY *creg_init()
{
	CLIENT_REGISTRY *creg = malloc(sizeof(CLIENT_REGISTRY));
	if(creg == NULL)
	{
		return NULL;
	}

	for(int i = 0; i < FD_SETSIZE; i++)
	{
		 creg->fds[i] = -1; //made them all -1 as starter val
	}
	creg->count =0;

	if(pthread_mutex_init(&creg->mutex, NULL) != 0)  //making sure mutex initializes
	{
		free(creg);
		return NULL;
	}

	if(sem_init(&creg->semaphore, 0, 0) != 0) //sem starts as 0
	{
		pthread_mutex_destroy(&creg->mutex);
		free(creg);
		return NULL;
	}
	debug("Initialized client registry");
	return creg;
}


void creg_fini(CLIENT_REGISTRY *cr)
{
	if(cr == NULL)
	{
		return;
	}
	pthread_mutex_destroy(&cr->mutex);
	sem_destroy(&cr->semaphore);
	free(cr);
	debug("Client registry finalized");
}

int creg_register(CLIENT_REGISTRY *cr, int fd)
{
	if(cr == NULL || fd < 0)
	{
		return -1;
	}

	pthread_mutex_lock(&cr->mutex); //ensuring safe share of rsrcs

	int index = -1;
	for(int i = 0; i < FD_SETSIZE; i++)
	{
		if(cr->fds[i] == -1)
		{
			index = i;
			break;
		}
	}

	if(index == -1)
	{
		pthread_mutex_unlock(&cr->mutex);
		debug("FD %d register failed, no empty index", fd);
		return -1;
	}

	cr->fds[index] = fd;
	cr->count++; //increment clients

	debug("Registered fd %d (count=%d)", fd, cr->count);
	pthread_mutex_unlock(&cr->mutex);
	return 0;
}

int creg_unregister(CLIENT_REGISTRY *cr, int fd)
{
	if(cr == NULL || fd < 0)
	{
		return -1;
	}

	pthread_mutex_lock(&cr->mutex);

	int fd_present = 0;
	for(int i =0; i < FD_SETSIZE; i++)
	{
		if(cr->fds[i] == fd)
		{
			cr->fds[i] = -1; //set to starter val
			cr->count--;
			fd_present = 1;
			break;
		}
	}

	if(!fd_present)
	{
		pthread_mutex_unlock(&cr->mutex);
		debug("Failed to unregister fd %d", fd);
		return -1;
	}
	debug("Unregistered fd %d count=%d", fd, cr->count);

	if(cr->count == 0)
	{
		sem_post(&cr->semaphore);
	}

	pthread_mutex_unlock(&cr->mutex);
	return 0;
}


void creg_wait_for_empty(CLIENT_REGISTRY *cr)
{
	if(cr == NULL)
	{
		return;
	}

	pthread_mutex_lock(&cr->mutex);
	int curr_count = cr->count;
	pthread_mutex_unlock(&cr->mutex);

	if(curr_count == 0)
	{
		debug("creg empty");
		return;
	}
	debug("waiting for creg to become empty(curr count=%d)", curr_count);

	sem_wait(&cr->semaphore);
	debug("creg is now empty");
}

void creg_shutdown_all(CLIENT_REGISTRY *cr)
{
	if(cr == NULL)
	{
		return;
	}

	pthread_mutex_lock(&cr->mutex);
	debug("Shutting down all %d connections", cr->count);

	for(int i =0; i<FD_SETSIZE; i++)
	{
		if(cr->fds[i] != -1)
		{
			debug("shutting down fd %d", cr->fds[i]);
			shutdown(cr->fds[i], SHUT_RD);
		}
	}
	pthread_mutex_unlock(&cr->mutex);
}