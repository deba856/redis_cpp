#include <iostream>
#include <cstdlib>
#include <string>
#include <cstring>
#include <unistd.h>
#include <sys/types.h>
#include <sys/socket.h>
#include <arpa/inet.h>
#include <netdb.h>
#include <thread>
#include <vector>
#include <sstream>
#include "redis_utils.hpp"


// void func(int client_fd) {

//   while (1) {
//     char buf[1024];
//     ssize_t n = read(client_fd, buf, sizeof(buf));

//     // std::cout<<buf<<"\n";
//     for (int i = 0; i < n - 4; i++) {
//       if (buf[i] == 'P' && buf[i + 1] == 'I' && buf[i + 2] == 'N' &&
//           buf[i + 3] == 'G') {

//         std::cout << "+PONG\r\n";
//         write(client_fd, "+PONG\r\n", 7);
//       }
//     }
//   }
// }

void func(int client_fd) {
    std::string buffer;

    while (true) {
        char temp[1024];
        int num_bytes = recv(client_fd, temp, sizeof(temp), 0);

        if (num_bytes <= 0) {
            std::cout << "Client disconnected." << std::endl;
            close(client_fd);
            break;
        }

        buffer.append(temp, num_bytes);

        while (!buffer.empty()) {
            RespValue cmd;
            bool success = parseRespFromString(buffer, cmd);
            if (!success) break; // wait for more data

            // Handle commands
            std::string response;
            if (cmd.type == RespType::Array && !cmd.array.empty()) {
                std::string command = cmd.array[0].str;

                if (command == "PING") {
                    response = "+PONG\r\n";
                } else if (command == "ECHO" && cmd.array.size() >= 2) {//ECHO command
                    response = "$" + std::to_string(cmd.array[1].str.size()) + "\r\n" + cmd.array[1].str + "\r\n";
                } else {
                    response = "-ERR unknown command\r\n";
                }

                send(client_fd, response.c_str(), response.size(), 0);
            }
        }
    }
}


int main(int argc, char **argv)
{
  // Flush after every std::cout / std::cerr
  std::cout << std::unitbuf;
  std::cerr << std::unitbuf;

  int server_fd = socket(AF_INET, SOCK_STREAM, 0);
  if (server_fd < 0)
  {
    std::cerr << "Failed to create server socket\n";
    return 1;
  }

  // Since the tester restarts your program quite often, setting SO_REUSEADDR
  // ensures that we don't run into 'Address already in use' errors
  int reuse = 1;
  if (setsockopt(server_fd, SOL_SOCKET, SO_REUSEADDR, &reuse, sizeof(reuse)) < 0)
  {
    std::cerr << "setsockopt failed\n";
    return 1;
  }

  struct sockaddr_in server_addr;
  server_addr.sin_family = AF_INET;
  server_addr.sin_addr.s_addr = INADDR_ANY;
  server_addr.sin_port = htons(6379);

  if (bind(server_fd, (struct sockaddr *)&server_addr, sizeof(server_addr)) != 0)
  {
    std::cerr << "Failed to bind to port 6379\n";
    return 1;
  }

  int connection_backlog = 5;
  if (listen(server_fd, connection_backlog) != 0)
  {
    std::cerr << "listen failed\n";
    return 1;
  }

  // struct sockaddr_in client_addr;
  // int client_addr_len = sizeof(client_addr);
  // std::cout << "Waiting for a client to connect...\n";

  // // You can use print statements as follows for debugging, they'll be visible when running tests.
  // std::cout << "Logs from your program will appear here!\n";

  // // Uncomment the code below to pass the first stage
  // //
  // int client_fd=accept(server_fd, (struct sockaddr *) &client_addr, (socklen_t *) &client_addr_len);
  // std::cout << "Client connected\n";

  // //multiple commands using the same client

  //  while (true) {
  //   char buffer[1024];
  //   int read_bytes = read(client_fd, buffer, sizeof(buffer) - 1);
  //   if (read_bytes < 0) {
  //     std::cerr << "Failed to read from client\n";
  //     return 1;
  //   }
  //   if (read_bytes == 0) {
  //     std::cout << "Client disconnected\n";
  //     break;
  //   }
  //   //for any input respond the PONG
  //   buffer[read_bytes] = '\0';
  //   std::cout << "Received: " << buffer << "\n";

  //   const char *response = "+PONG\r\n";
  //   send(client_fd, response, strlen(response), 0);
  // }

  // now we want multiple client send the command
  std::vector<std::thread> v;
  while (1) {
    struct sockaddr_in client_addr;
    int client_addr_len = sizeof(client_addr);
    std::cout << "Waiting for a client to connect...\n";
    int client_fd = accept(server_fd, (struct sockaddr *)&client_addr,
                           (socklen_t *)&client_addr_len);
    std::cout << "Client connected\n";

    std::thread(func, client_fd).detach();
    // v.push_back(t1);
  }
  // close(client_fd);
  close(server_fd);


  return 0;
}
