#include <unistd.h>
#include <errno.h>
#include <stdlib.h>
#include <string.h>
#include <arpa/inet.h>

#include "protocol.h"
#include "debug.h"


//sending packet with header and payload
int proto_send_packet(int fd, BRS_PACKET_HEADER *hdr, void *payload)
{
	size_t hdr_len = sizeof(BRS_PACKET_HEADER);
	char *hdr_ptr = (char *)hdr;
	size_t bytes_sent = 0;

	while(bytes_sent < hdr_len)
	{
		ssize_t len = write(fd, hdr_ptr + bytes_sent, hdr_len - bytes_sent);
		if(len < 0)
		{
			if(errno == EINTR) //if interruption then error
			{
				continue;
			}
			debug("%s error when writing header", strerror(errno));
			return -1;
		}
		if(len == 0)
		{
			debug("Connection terminated while writing header");
			return -1;
		}
		bytes_sent += len;
	}

	uint16_t payload_len = ntohs(hdr->size); //network to host byte?

	if(payload_len > 0 && payload != NULL) //if there is a payload
	{
		char *payload_ptr = (char *)payload;
		bytes_sent = 0;

		while(bytes_sent < payload_len) //making sure payload goes through
		{
			ssize_t len = write(fd, payload_ptr + bytes_sent, payload_len - bytes_sent);
			if(len < 0)
			{
				if(errno == EINTR)
				{
					continue;
				}
				debug("%s error writing payload", strerror(errno));
				return -1;
			}
			if(len == 0)
			{
				debug("Connection clodes while writing payload");
				return -1;
			}
			bytes_sent += len;
		}
	}

	return 0;
}

//protocol for receiving a packet and blocking
int proto_recv_packet(int fd, BRS_PACKET_HEADER *hdr, void **payloadp)
{
	size_t hdr_len = sizeof(BRS_PACKET_HEADER);
	char *hdr_ptr = (char *)hdr;
	size_t bytes_received = 0;

	while(bytes_received < hdr_len)
	{
		ssize_t len = read(fd, hdr_ptr + bytes_received, hdr_len - bytes_received);
		if(len < 0)
		{
			
			if(errno == EINTR)
			{
				continue;
			}
			debug(" %s error while reading header", strerror(errno));
			return -1;
		}
		if(len == 0)
		{
			debug("EOF when reading header, connection closed");
			return -1;
		}
		bytes_received +=len;
	}

	uint16_t payload_len = ntohs(hdr->size);

	*payloadp = NULL;

	if(payload_len > 0)
	{
		void *payload = malloc(payload_len);
		if(payload == NULL)
		{
			debug("Failed to alloc mem for payload");
			errno = ENOMEM;
			return -1;
		}

		char *payload_ptr = (char *)payload;
		bytes_received = 0;

		while(bytes_received < payload_len)
		{
			ssize_t len =read(fd, payload_ptr + bytes_received, payload_len - bytes_received);
			if(len < 0)
			{
				if(errno == EINTR)
				{
					continue;
				}
				debug("Error reading payload %s", strerror(errno));
				free(payload);
				return -1;
			}
			if(len == 0)
			{
				debug("EOF read on payload, connection closed");
				free(payload);
				return -1;
			}
			bytes_received += len;

		}

		*payloadp = payload;
	}
	return 0;
}