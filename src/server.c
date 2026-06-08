#include <stdlib.h>
#include <pthread.h>
#include <unistd.h>
#include <time.h>
#include <string.h>
#include <arpa/inet.h>

#include "server.h"
#include "client_registry.h"
#include "exchange.h"
#include "trader.h"
#include "protocol.h"
#include "debug.h"


static void check_logged_in(int fd, void *payload)
{
	debug("[%d] Not logged in, sending NACK", fd);
	BRS_PACKET_HEADER nack_hdr;
	memset(&nack_hdr, 0 , sizeof(nack_hdr));
	nack_hdr.type = BRS_NACK_PKT;
	proto_send_packet(fd, &nack_hdr, NULL);
	free(payload);
}

static void send_status(TRADER *trader)
{
	BRS_STATUS_INFO info;
	memset(&info, 0, sizeof(info));
	ACCOUNT *acc = trader_get_account(trader);
	exchange_get_status(exchange, acc, &info);
	trader_send_ack(trader, &info);
}

void *brs_client_service(void *arg)
{
	int client_fd = *((int *) arg);
	free(arg);

	debug("[%d] Starting client service", client_fd);
	pthread_detach(pthread_self());

	if(creg_register(client_registry, client_fd) < 0)
	{
		error("[%d] Failed to register client", client_fd);
		close(client_fd);
		return NULL;
	}

	TRADER *trader = NULL;

	//main service loop
	while(1)
	{
		BRS_PACKET_HEADER hdr;
		void *payload = NULL;

		if(proto_recv_packet(client_fd, &hdr, &payload) < 0)
		{
			debug("[%d] Connection terminated/error reciving packet", client_fd);
			break;
		}

		BRS_PACKET_TYPE type = hdr.type;

		switch(type)
		{
			case BRS_LOGIN_PKT:
			{
				debug("[%d] LOGIN packet received", client_fd);
				if(trader != NULL)
				{
					debug("[%d] Already logged in", client_fd);
					trader_send_nack(trader);
					if(payload)
					{
						free(payload);
					}
					break;
				}

				uint16_t username_len = ntohs(hdr.size);
				if(username_len == 0 || payload == NULL)
				{
					debug("[%d] Invalid LOGIN packet", client_fd);
					BRS_PACKET_HEADER nack_hdr;
					memset(&nack_hdr, 0, sizeof(nack_hdr));
					nack_hdr.type = BRS_NACK_PKT;
					proto_send_packet(client_fd, &nack_hdr, NULL);
					if(payload)
					{
						free(payload);
					}
					break;
				}

				char *username = malloc(username_len + 1);
				if(username == NULL)
				{
					debug("[%d] Failed to alloc username", client_fd);
					BRS_PACKET_HEADER nack_hdr;
					memset(&nack_hdr, 0, sizeof(nack_hdr));
					nack_hdr.type = BRS_NACK_PKT;
					proto_send_packet(client_fd, &nack_hdr, NULL);
					free(payload);
					break;
				}
				memcpy(username, payload, username_len);
				username[username_len] = '\0';

				trader = trader_login(client_fd, username);
				free(username);

				if(trader == NULL)
				{
					debug("[%d] Login failed", client_fd);
					BRS_PACKET_HEADER nack_hdr;
					memset(&nack_hdr, 0, sizeof(nack_hdr));
					nack_hdr.type = BRS_NACK_PKT;
					proto_send_packet(client_fd, &nack_hdr, NULL);
				}
				else
				{
					debug("[%d] Login successful", client_fd);
					trader_send_ack(trader, NULL);
				}

				if(payload)
				{
					free(payload);
				}
				break;
			}
			case BRS_STATUS_PKT:
			{
				debug("[%d] STATUS packet recevied", client_fd);
				if(trader == NULL)
				{
					check_logged_in(client_fd, payload);
					break;
				}

				send_status(trader);
				if(payload)
				{
					free(payload);
				}
				break;
			}
			case BRS_DEPOSIT_PKT: {
				debug("[%d] DEPOSIT packet recevied", client_fd);
				if(trader == NULL)
				{
					check_logged_in(client_fd, payload);
					if(payload)
					{
						free(payload);
					}
					break;
				}

				if(payload == NULL)
				{
					trader_send_nack(trader);
					break;
				}

				BRS_FUNDS_INFO  *funds = (BRS_FUNDS_INFO *)payload;
				funds_t amount = ntohl(funds->amount);

				ACCOUNT *acc = trader_get_account(trader);
				account_increase_balance(acc, amount);

				send_status(trader);
				free(payload);
				break;
			}
			case BRS_WITHDRAW_PKT : 
			{
				debug("[%d] WITHDRAWAL packet recevied", client_fd);
				if(trader == NULL)
				{
					check_logged_in(client_fd, payload);
					if(payload)
					{
						free(payload);
					}
					break;
				}

				if(payload == NULL)
				{
					trader_send_nack(trader);
					break;
				}

				BRS_FUNDS_INFO  *funds = (BRS_FUNDS_INFO *)payload;
				funds_t amount = ntohl(funds->amount);
				ACCOUNT *acc = trader_get_account(trader);

				if(account_decrease_balance(acc, amount) < 0)
				{
					debug("[%d] Insufficient funds for withdrawal", client_fd);
					trader_send_nack(trader);
				}
				else
				{
					send_status(trader);
				}

				free(payload);
				break;
			}
			case BRS_ESCROW_PKT:
			{
				debug("[%d] ESCROW packet recevied", client_fd);
				if(trader == NULL)
				{
					check_logged_in(client_fd, payload);
					if(payload)
					{
						free(payload);
					}
					break;
				}

				if(payload == NULL)
				{
					trader_send_nack(trader);
					break;
				}

				BRS_ESCROW_INFO *esc_info = (BRS_ESCROW_INFO *)payload;
				quantity_t quantity = ntohl(esc_info->quantity);

				ACCOUNT *acc = trader_get_account(trader);
				account_increase_inventory(acc, quantity);
				send_status(trader);
				free(payload);
				break;
			}
			case BRS_RELEASE_PKT:
			{
				debug("[%d] RELEASE packet recevied", client_fd);
				if(trader == NULL)
				{
					check_logged_in(client_fd, payload);
					if(payload)
					{
						free(payload);
					}
					break;
				}

				if(payload == NULL)
				{
					trader_send_nack(trader);
					break;
				}

				BRS_ESCROW_INFO *esc_info = (BRS_ESCROW_INFO *)payload;
				quantity_t quantity = ntohl(esc_info->quantity);

				ACCOUNT *acc = trader_get_account(trader);

				if(account_decrease_inventory(acc, quantity) < 0)
				{
					debug("[%d] Insufficient inventory for release", client_fd);
					trader_send_nack(trader);
				}
				else
				{
					send_status(trader);
				}

				free(payload);
				break;
			}
			case BRS_BUY_PKT:
			{
				debug("[%d] BUY packet recevied", client_fd);
				if(trader == NULL)
				{check_logged_in(client_fd, payload);
					if(payload)
					{
						free(payload);
					}
					break;
				}

				if(payload == NULL)
				{
					trader_send_nack(trader);
					break;
				}

				BRS_ORDER_INFO *order_info = (BRS_ORDER_INFO *)payload;
				quantity_t quantity = ntohl(order_info->quantity);
				funds_t price = ntohl(order_info->price);
				debug("[%d] Posting buy order: quantity %u price %u", client_fd, quantity, price);
				orderid_t order_id = exchange_post_buy(exchange, trader, quantity, price);

				if(order_id == 0)
				{
					debug("[%d] Faile to post buy order", client_fd);
					trader_send_nack(trader);
				}
				else
				{
					debug("[%d] Posted buy order %d", client_fd, order_id);
					BRS_STATUS_INFO info;
					memset(&info, 0, sizeof(info));
					ACCOUNT *acc = trader_get_account(trader);
					exchange_get_status(exchange, acc, &info);
					info.orderid = htonl(order_id);
					trader_send_ack(trader, &info);
				}
				free(payload);
				break;
			}
			case BRS_SELL_PKT:
			{
				debug("[%d] SELL packet recevied", client_fd);
				if(trader == NULL)
				{
					check_logged_in(client_fd, payload);
					if(payload)
					{
						free(payload);
					}
					break;
				}

				if(payload == NULL)
				{
					trader_send_nack(trader);
					break;
				}

				BRS_ORDER_INFO *order_info = (BRS_ORDER_INFO *)payload;
				quantity_t quantity = ntohl(order_info->quantity);
				funds_t price = ntohl(order_info->price);
				debug("[%d] Posting sell order: quantity %u price %u", client_fd, quantity, price);

				orderid_t order_id = exchange_post_sell(exchange, trader, quantity, price);

				if(order_id == 0)
				{
					debug("[%d] Failed to post sell order", client_fd);
					trader_send_nack(trader);
				}
				else
				{
					debug("[%d] Posted sell order %d", client_fd, order_id);
					BRS_STATUS_INFO info;
					memset(&info, 0, sizeof(info));
					ACCOUNT *acc = trader_get_account(trader);
					exchange_get_status(exchange, acc, &info);
					info.orderid = htonl(order_id);
					trader_send_ack(trader, &info);
				}

				free(payload);
				break;
			}
			case BRS_CANCEL_PKT:
			{
				debug("[%d] CANCEL packet recevied", client_fd);
				if(trader == NULL)
				{
					check_logged_in(client_fd, payload);
					if(payload)
					{
						free(payload);
					}
					break;
				}

				if(payload == NULL)
				{
					trader_send_nack(trader);
					break;
				}

				BRS_CANCEL_INFO *cancel_info = (BRS_CANCEL_INFO *)payload;
				orderid_t order_id = ntohl(cancel_info->order);
				quantity_t quantity = 0;

				if(exchange_cancel(exchange, trader, order_id, &quantity) < 0)
				{
					debug("[%d] Failed to cancel order %d", client_fd, order_id);
					trader_send_nack(trader);
				}
				else
				{
					debug("[%d] Canceled order %d", client_fd, order_id);
					BRS_STATUS_INFO info;
					memset(&info, 0, sizeof(info));
					ACCOUNT *acc = trader_get_account(trader);
					exchange_get_status(exchange, acc, &info);
					info.orderid = htonl(order_id);
					info.quantity = htonl(quantity);
					trader_send_ack(trader, &info);
				}

				free(payload);
				break;
			}
			default:
				debug("[%d] Unknown packet type %d", client_fd, type);
				if(payload)
				{
					free(payload);
				}
				break;
		}
	}

	debug("[%d] Logging out trader", client_fd);

	if(trader != NULL)
	{
		trader_logout(trader);
	}

	creg_unregister(client_registry, client_fd);
	close(client_fd);
	debug("[%d] Ending client servive", client_fd);

	return NULL;
}