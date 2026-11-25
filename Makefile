all:
	gcc -o main_server main_server.c -pthread

clean:
	rm main_server
