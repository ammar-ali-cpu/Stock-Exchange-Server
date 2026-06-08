#include <stdlib.h>
#include <string.h>
#include <pthread.h>
#include <time.h>
#include <arpa/inet.h>

#include "trader.h"
#include "debug.h"
#include "protocol.h"



struct trader
{
	int fd;
	ACCOUNT *account;
	int refcount;
	pthread_mutex_t mutex;
};


typedef struct trader_map
{
	TRADER *traders[MAX_TRADERS];
	int count;
	pthread_mutex_t mutex;
} TRADER_MAP;

static TRADER_MAP trader_map;

int traders_init(void)
{
	debug("Initialize trader module");

	for(int i = 0; i <MAX_TRADERS; i++)
	{
		trader_map.traders[i] = NULL; //initialize to null
	}

	trader_map.count = 0;

	if(pthread_mutex_init(&trader_map.mutex, NULL) != 0)
	{
		error("Failed to initialize trader map mutex");
		return -1;
	}
	return 0;
}

void traders_fini(void)
{
	debug("Finalize trader module");
	pthread_mutex_lock(&trader_map.mutex);
	
	for(int i =0; i <MAX_TRADERS; i++)
	{
		if(trader_map.traders[i] != NULL)
		{
			TRADER *trader = trader_map.traders[i];
			debug("Trader %p still logged in during finalization", trader);
			pthread_mutex_destroy(&trader->mutex);
			free(trader);
			trader_map.traders[i] = NULL;
		}
	}
	pthread_mutex_unlock(&trader_map.mutex);
	pthread_mutex_destroy(&trader_map.mutex);
}

TRADER *trader_login(int fd, char *name)
{
	if(name == NULL || fd < 0)
	{
		return NULL;
	}

	ACCOUNT *account = account_lookup(name);
	if(account == NULL)
	{
		error("Account not found for user %s", name);
		return NULL;
	}
	pthread_mutex_lock(&trader_map.mutex);

	if(trader_map.count >= MAX_TRADERS)
	{
		pthread_mutex_unlock(&trader_map.mutex);
		error("Max traders reached, cannot login as %s", name);
		return NULL;
	}

	TRADER *trader = malloc(sizeof(TRADER));
	if(trader == NULL)
	{
		pthread_mutex_unlock(&trader_map.mutex);
		error("Failed to alloc trader for %s", name);
		return NULL;
	}

	trader->fd = fd;
	trader->account = account;
	trader->refcount = 1;

	pthread_mutexattr_t attr;
	pthread_mutexattr_init(&attr);
	pthread_mutexattr_settype(&attr, PTHREAD_MUTEX_RECURSIVE);

	if(pthread_mutex_init(&trader->mutex, &attr) != 0)
	{
		pthread_mutexattr_destroy(&attr);
		free(trader);
		pthread_mutex_unlock(&trader_map.mutex);
		error("Failed to initialize mutex for trader %s", name);
		return NULL;
	}

	pthread_mutexattr_destroy(&attr);

	for(int i = 0; i <MAX_TRADERS; i++)
	{
		if(trader_map.traders[i] == NULL)
		{
			trader_map.traders[i] = trader;
			trader_map.count++;
			break;
		}
	}

	debug("Created new trader %p with name %s", trader, name);
	pthread_mutex_unlock(&trader_map.mutex);
	return trader;
}


void trader_logout(TRADER *trader)
{
	if(trader == NULL)
	{
		return;
	}
	debug("Log out trader %p on client %d", trader, trader->fd);
	pthread_mutex_lock(&trader_map.mutex);

	for(int i =0; i < MAX_TRADERS; i++)
	{
		if(trader_map.traders[i] == trader)
		{
			trader_map.traders[i] = NULL;
			trader_map.count--;
			break;
		}
	}
	pthread_mutex_unlock(&trader_map.mutex);
	trader_unref(trader, "trader logged out");
}

TRADER *trader_ref(TRADER *trader, char *why)
{
	if(trader == NULL)
	{
		return NULL;
	}
	pthread_mutex_lock(&trader->mutex);
	int old = trader->refcount;
	trader->refcount++;
	debug("Increased refcount on trader %p from %d to %d, %s", trader, old, trader->refcount, why);
	(void)old;

	pthread_mutex_unlock(&trader->mutex);
	return trader;
}

void trader_unref(TRADER *trader, char *why)
{
	if(trader == NULL)
	{
		return;
	}
	pthread_mutex_lock(&trader->mutex);
	int old = trader->refcount;

	if(trader->refcount == 0)
	{
		pthread_mutex_unlock(&trader->mutex);
		error("Attempt to unref trader %p with refcount 0", trader);
		abort();
	}
	trader->refcount--;

	debug("Decreased refcount on trade %p from %d to %d, %s", trader, old, trader->refcount, why);
	(void)old;

	int to_free = (trader->refcount == 0);
	pthread_mutex_unlock(&trader->mutex);

	if(to_free)
	{
		debug("Free trade %p", trader);
		pthread_mutex_destroy(&trader->mutex);
		free(trader);
	}
}


ACCOUNT *trader_get_account(TRADER *trader)
{
	if(trader == NULL)
	{
		return NULL;
	}
	return trader->account;
}

int trader_send_packet(TRADER *trader, BRS_PACKET_HEADER *pkt, void *data)
{
	if(trader == NULL || pkt == NULL)
	{
		return -1;
	}

	pthread_mutex_lock(&trader->mutex);
	debug("Send pkt client %d type %d for trader %p", trader->fd, pkt->type, trader);

	struct timespec ts;
	clock_gettime(CLOCK_REALTIME, &ts);
	pkt->timestamp_sec = htonl(ts.tv_sec);
	pkt->timestamp_nsec = htonl(ts.tv_nsec);

	int pack = proto_send_packet(trader->fd, pkt, data);
	pthread_mutex_unlock(&trader->mutex);
	return pack;
}

int trader_broadcast_packet(BRS_PACKET_HEADER *pkt, void *data)
{
	if(pkt == NULL)
	{
		return -1;
	}
	debug("Attempt to Broadcast");
	pthread_mutex_lock(&trader_map.mutex);

	TRADER *to_send[MAX_TRADERS];
	int num_traders = 0;

	for(int i = 0; i<MAX_TRADERS; i++)
	{
		if(trader_map.traders[i] != NULL)
		{
			to_send[num_traders++] = trader_map.traders[i];
		}
	}

	pthread_mutex_unlock(&trader_map.mutex);

	for(int i = 0; i<num_traders; i++)
	{
		trader_send_packet(to_send[i], pkt, data);
	}
	return 0;
}


int trader_send_ack(TRADER *trader, BRS_STATUS_INFO *info)
{
	if(trader == NULL)
	{
		return -1;
	}
	BRS_PACKET_HEADER hdr;
	memset(&hdr, 0, sizeof(hdr));
	hdr.type = BRS_ACK_PKT;

	if(info != NULL)
	{
		hdr.size = htons(sizeof(BRS_STATUS_INFO));
		return trader_send_packet(trader, &hdr, info);
	}
	else
	{
		hdr.size = 0;
		return trader_send_packet(trader, &hdr, NULL);
	}
}


int trader_send_nack(TRADER *trader)
{
	if(trader == NULL)
	{
		return -1;
	}

	BRS_PACKET_HEADER hdr;
	memset(&hdr, 0, sizeof(hdr));
	hdr.type = BRS_NACK_PKT;
	hdr.size = 0;

	return trader_send_packet(trader, &hdr, NULL);
}





