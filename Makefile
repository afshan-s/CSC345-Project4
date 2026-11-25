all:
	gcc -o main_server main_server.c -pthread

clean:
	main_server