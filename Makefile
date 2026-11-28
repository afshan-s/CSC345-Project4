all:
	gcc -o main_server main_server.c -pthread
	gcc -o main_client main_client.c -pthread -lssh

clean:
	rm -f main_server main_client
