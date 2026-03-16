#include <iostream>
#include <cstdlib>
#include <string>
#include <cstring>
#include <unistd.h>
#include <sys/types.h>
#include <sys/socket.h>
#include <arpa/inet.h>
#include <netdb.h>
#include <poll.h>
#include <unordered_map>
#include <vector>
#include <algorithm>
#include <chrono>
#include <deque>
#include <set>
#include <unordered_set>
#include <cmath>
#include <climits> //for LLONG_MAX
#include <fstream>
#include <sstream>
#include <iomanip>
#include <cstdint>
// #include <openssl/bio.h>
// #include <openssl/evp.h>
// #include <openssl/buffer.h>

#include <openssl/sha.h>
#include <iomanip>

using namespace std;

string empty_rdb =
    "\x52\x45\x44\x49\x53\x30\x30\x30\x39\xfa\x09\x72\x65\x64\x69\x73\x2d"
    "\x76\x65\x72\x05\x37\x2e\x32\x2e\x30\xfa\x0a\x72\x65\x64\x69\x73\x2d"
    "\x62\x69\x74\x73\xc0\x40\xfa\x05\x63\x74\x69\x6d\x65\xc2\x6d\x08\xbc"
    "\x65\xfa\x08\x75\x73\x65\x64\x2d\x6d\x65\x6d\xc2\xb0\xc4\x10\x00\xfa"
    "\x08\x61\x6f\x66\x2d\x62\x61\x73\x65\xc0\x00\xff\xf0\x6e\x3b\xfe\xc0"
    "\xff\x5a\xa2";

vector<int> replicas;
int master_fd = -1; // global master socket connectuion

// ================= PUB/SUB STATE =================
unordered_map<int, unordered_set<string>> client_subscriptions; // we use unordered_set because we donot want to subscribe the same channel twice for the same client

// ================= ACL STATE =================
struct AclUser
{
  bool nopass = true;
  vector<string> passwords;
};

unordered_map<string, AclUser> gAclUsers;

// ================= CLIENT STATE =================
// for authentication purpose,after adding passsword to default user then all next connections will be unauthenticated
struct ClientState
{
  bool is_authenticated = false;
  string username = "";
};

unordered_map<int, ClientState> client_states;

// ================= STORAGE =================
enum class ValueType
{
  STRING,
  LIST,
  STREAM,
  ZSET // <-- ZSET
};

struct StreamEntry
{
  long long ms;
  long long seq;
  string id;
  vector<pair<string, string>> fields; // key_value pair
};

struct Entry
{
  ValueType type = ValueType::STRING;
  string strValue;
  deque<string> listValue; // for lpush,rpush,lpop,rpop
  vector<StreamEntry> streamValue;

  // ---> NEW: ZSET Storage <---
  set<pair<double, string>> zsetScoreMap;      // Sorts automatically by score, then member name O(logn)
  unordered_map<string, double> zsetMemberMap; // Fast O(1) lookups by member name

  long long expiry = -1; // epoch milliseconds
};

unordered_map<string, Entry> gStorage;

// BLPOP is blocking.

// But your server must NOT block the entire process.

// so what do you do?

// mark client as blocked
// skip reading from that fd
// keep poll running for other clients

// This is cooperative blocking.
// done for BLOP command need to keep tracjk of the blocked clients
struct BlockedClient
{
  int fd;
  long long expireTime; // -1 if infinite
};

unordered_map<string, deque<BlockedClient>> blpopWaiters;

// track blocked clients
unordered_set<int> blockedFDs;

struct XReadBlockedClient
{
  int fd;
  string key;
  long long startMs;
  long long startSeq;
  long long expireTime;
};

vector<XReadBlockedClient> xreadWaiters;

// Transaction state per client
// we will keep track of the transaction...
unordered_map<int, bool> inTransaction;
unordered_map<int, vector<vector<string>>> transactionQueue;

// ================= RDB CONFIG =================
string config_dir = "";
string config_dbfilename = "";

// for replication INFO
bool isReplica = false;
string masterHost = "";
int masterPort = 0;

string masterReplId = "8371b4fb1155b71f4a04d3e1bc3e18c4a990aeeb";
long long masterReplOffset = 0;

string masterBuffer;

struct WaitBlockedClient
{
  int fd;
  int numreplicas;
  long long targetOffset;
  long long expireTime;
};

vector<WaitBlockedClient> waitWaiters;
unordered_map<int, long long> replica_offsets; // fd -> acked offset

// three steps of replications
// PING
// PEPLCONF -- listning port,capa psync2
void read_master_response(int sock)
{
  char buffer[1024];
  recv(sock, buffer, sizeof(buffer), 0);
}

void send_ping_to_master(int sock)
{
  string ping = "*1\r\n$4\r\nPING\r\n";

  send(sock, ping.c_str(), ping.size(), 0);
}

void send_replconf_listening_port(int sock, int port)
{
  string p = to_string(port);

  string msg = "*3\r\n";
  msg += "$8\r\nREPLCONF\r\n";
  msg += "$14\r\nlistening-port\r\n";
  msg += "$" + to_string(p.size()) + "\r\n";
  msg += p + "\r\n";

  send(sock, msg.c_str(), msg.size(), 0);
}

void send_replconf_capa(int sock)
{
  string msg;

  msg += "*3\r\n";
  msg += "$8\r\nREPLCONF\r\n";
  msg += "$4\r\ncapa\r\n";
  msg += "$6\r\npsync2\r\n";

  send(sock, msg.c_str(), msg.size(), 0);
}

void send_psync(int sock)
{
  string msg;

  msg += "*3\r\n";
  msg += "$5\r\nPSYNC\r\n";
  msg += "$1\r\n?\r\n";
  msg += "$2\r\n-1\r\n";

  send(sock, msg.c_str(), msg.size(), 0);
}

void read_rdb_file(int sock)
{
  char buffer[4096];
  recv(sock, buffer, sizeof(buffer), 0);
}

long long current_time_ms()
{
  return chrono::duration_cast<chrono::milliseconds>(
             chrono::system_clock::now().time_since_epoch())
      .count();
}

void mark_client_as_blocked(int fd)
{
  blockedFDs.insert(fd);
}

void unblock_client(int fd)
{
  blockedFDs.erase(fd);
}

// ================= RESP PARSER =================

vector<string> resp_parser(char *arr)
{
  vector<string> res;
  int pos = 0;

  if (arr[pos] != '*')
    return res;

  pos++;

  string numStr;
  while (arr[pos] != '\r')
  {
    numStr += arr[pos++];
  }

  int num = stoi(numStr);
  pos += 2; // skip \r\n

  for (int i = 0; i < num; i++)
  {
    if (arr[pos] != '$')
      return {};
    pos++;

    string lenStr;
    while (arr[pos] != '\r')
    {
      lenStr += arr[pos++];
    }

    int len = stoi(lenStr);
    pos += 2; // skip \r\n

    string s(arr + pos, len);
    pos += len;
    pos += 2; // skip \r\n

    res.push_back(s);
  }

  return res;
}

// ================= GEOHASH CALCULATOR =================
// it takes the longitude and latitude, cuts the world in half repeatedly, and records whether your point falls
// in the top/bottom or left/right half. It interleaves those binary choices into a massive 52-bit integer.
// uint64_t calculate_geohash(double lon, double lat)
// {
//   double min_lat = -85.05112878, max_lat = 85.05112878;
//   double min_lon = -180.0, max_lon = 180.0;

//   uint64_t score = 0;

//   for (int i = 0; i < 26; i++)
//   {
//     // Longitude bit
//     double mid_lon = (min_lon + max_lon) / 2.0;
//     if (lon >= mid_lon)
//     {
//       score = (score << 1) | 1;
//       min_lon = mid_lon;
//     }
//     else
//     {
//       score = (score << 1) | 0;
//       max_lon = mid_lon;
//     }

//     // Latitude bit
//     double mid_lat = (min_lat + max_lat) / 2.0;
//     if (lat >= mid_lat)
//     {
//       score = (score << 1) | 1;
//       min_lat = mid_lat;
//     }
//     else
//     {
//       score = (score << 1) | 0;
//       max_lat = mid_lat;
//     }
//   }

//   return score;
// }

struct Coordinates
{
  double latitude;
  double longitude;
};

uint64_t encode(double latitude, double longitude);
Coordinates decode(uint64_t geo_code);

//--------SHA-256---------
string compute_sha256(const string &input)
{
  unsigned char hash[SHA256_DIGEST_LENGTH];
  SHA256((const unsigned char *)input.c_str(), input.size(), hash);

  stringstream ss;
  for (int i = 0; i < SHA256_DIGEST_LENGTH; i++)
  {
    ss << hex << setw(2) << setfill('0') << (int)hash[i];
  }
  return ss.str();
}

// ================= COMMAND HANDLER =================

string handle_command(const vector<string> &parsed, int client_fd)
{

  if (parsed.empty())
    return "-ERR empty command\r\n";

  string cmd = parsed[0];
  transform(cmd.begin(), cmd.end(), cmd.begin(), ::toupper);

  // ---The Auth Guard ---
  // Always allow commands coming from the master server
  if (client_fd != master_fd && cmd != "AUTH" && cmd != "QUIT") {
      if (!client_states[client_fd].is_authenticated) {
          return "-NOAUTH Authentication required.\r\n";
      }
  }

  // If this client has active subscriptions, they are in Subscribed Mode
  if (client_subscriptions.count(client_fd) > 0 && !client_subscriptions[client_fd].empty())
  {
    // Check if the command is in the whitelist
    if (cmd != "SUBSCRIBE" && cmd != "UNSUBSCRIBE" &&
        cmd != "PSUBSCRIBE" && cmd != "PUNSUBSCRIBE" &&
        cmd != "PING" && cmd != "QUIT" && cmd != "RESET")
    {
      // Convert the command to lowercase for the error message
      string cmd_lower = parsed[0];
      transform(cmd_lower.begin(), cmd_lower.end(), cmd_lower.begin(), ::tolower);

      return "-ERR Can't execute '" + cmd_lower + "': only (P|S)SUBSCRIBE / (P|S)UNSUBSCRIBE / PING / QUIT / RESET are allowed in this context\r\n";
    }
  }

  // If inside MULTI → queue commands
  if (inTransaction[client_fd] && cmd != "EXEC" && cmd != "MULTI" && cmd != "DISCARD")
  {
    transactionQueue[client_fd].push_back(parsed);
    return "+QUEUED\r\n";
  }

  // -------- PING --------
  if (cmd == "PING")
  {
    // Check if the client is in Subscribed Mode
    bool is_subscribed = client_subscriptions.count(client_fd) > 0 && !client_subscriptions[client_fd].empty();

    if (is_subscribed)
    {
      // If the tester sends an argument with PING (e.g., PING "hello")
      if (parsed.size() > 1)
      {
        string msg = parsed[1];
        return "*2\r\n$4\r\npong\r\n$" + to_string(msg.size()) + "\r\n" + msg + "\r\n";
      }
      // If no argument is provided, return empty bulk string
      else
      {
        return "*2\r\n$4\r\npong\r\n$0\r\n\r\n";
      }
    }

    // Normal mode response
    return "+PONG\r\n";
  }

  // -------- ECHO --------
  if (cmd == "ECHO")
  {
    if (parsed.size() < 2)
      return "-ERR wrong number of arguments\r\n";

    return "$" + to_string(parsed[1].size()) + "\r\n" +
           parsed[1] + "\r\n";
  }

  // -------- SET --------
  // set key value
  // parsed=["set" "key" "value"]
  // O(1)
  if (cmd == "SET")
  {
    if (parsed.size() < 3)
      return "-ERR wrong number of arguments\r\n";

    string key = parsed[1];
    string value = parsed[2];

    long long expiry = -1;

    // Optional EX / PX
    if (parsed.size() >= 5)
    {
      string option = parsed[3];
      transform(option.begin(), option.end(), option.begin(), ::toupper);

      long long ttl = stoll(parsed[4]);

      if (option == "EX")
      {
        expiry = current_time_ms() + ttl * 1000;
      }
      else if (option == "PX")
      {
        expiry = current_time_ms() + ttl;
      }
    }

    Entry e;
    e.type = ValueType::STRING;
    e.strValue = value;
    e.expiry = expiry;
    gStorage[key] = e;

    return "+OK\r\n";
  }

  // -------- GET --------
  if (cmd == "GET")
  {
    if (parsed.size() < 2)
      return "-ERR wrong number of arguments\r\n";

    string key = parsed[1];
    auto it = gStorage.find(key);

    if (it == gStorage.end())
      return "$-1\r\n";

    // Lazy expiry
    if (it->second.expiry != -1 &&
        current_time_ms() > it->second.expiry)
    {
      gStorage.erase(it);
      return "$-1\r\n";
    }

    // Type safety
    if (it->second.type != ValueType::STRING)
      return "-WRONGTYPE Operation against a key holding the wrong kind of value\r\n";

    string &val = it->second.strValue;

    return "$" + to_string(val.size()) + "\r\n" +
           val + "\r\n";
  }

  // -------- RPUSH --------
  if (cmd == "RPUSH")
  {
    if (parsed.size() < 3)
      return "-ERR wrong number of arguments\r\n";

    string key = parsed[1];

    bool keyExists = gStorage.find(key) != gStorage.end();

    Entry &entry = gStorage[key];

    // If key did not exist → initialize list
    if (!keyExists)
    {
      entry.type = ValueType::LIST;
    }

    // Type safety
    if (entry.type != ValueType::LIST)
    {
      return "-WRONGTYPE Operation against a key holding the wrong kind of value\r\n";
    }

    for (int i = 2; i < parsed.size(); i++)
      entry.listValue.push_back(parsed[i]);

    int newSize = entry.listValue.size(); // compute BEFORE wake

    auto &queue = blpopWaiters[key];

    while (!queue.empty() && !entry.listValue.empty())
    {
      BlockedClient bc = queue.front();
      queue.pop_front();

      string val = entry.listValue.front();
      entry.listValue.pop_front();

      string resp = "*2\r\n";
      resp += "$" + to_string(key.size()) + "\r\n" + key + "\r\n";
      resp += "$" + to_string(val.size()) + "\r\n" + val + "\r\n";

      send(bc.fd, resp.c_str(), resp.size(), 0);
      unblock_client(bc.fd);
    }

    return ":" + to_string(newSize) + "\r\n";
  }

  // -------- LRANGE --------
  if (cmd == "LRANGE")
  {
    if (parsed.size() < 4)
      return "-ERR wrong number of arguments\r\n";

    string key = parsed[1];

    // If key doesn't exist → empty array
    if (gStorage.find(key) == gStorage.end())
      return "*0\r\n";

    Entry &entry = gStorage[key];

    // Type safety
    if (entry.type != ValueType::LIST)
      return "-WRONGTYPE Operation against a key holding the wrong kind of value\r\n";

    int start = stoi(parsed[2]);
    int stop = stoi(parsed[3]);

    int n = entry.listValue.size();

    // for negative index
    if (start < 0)
      start = n + start;
    if (stop < 0)
      stop = n + stop;

    // Clamp to bounds
    if (start < 0)
      start = 0;
    if (stop < 0)
      stop = 0;

    // If start >= size → empty
    if (start >= n)
      return "*0\r\n";

    // Clamp stop
    if (stop >= n)
      stop = n - 1;

    // If start > stop → empty
    if (start > stop)
      return "*0\r\n";

    // Build RESP array
    string response = "*" + to_string(stop - start + 1) + "\r\n";

    for (int i = start; i <= stop; i++)
    {
      string &val = entry.listValue[i];
      response += "$" + to_string(val.size()) + "\r\n" + val + "\r\n";
    }

    return response;
  }

  // -------- LPUSH --------
  if (cmd == "LPUSH")
  {
    if (parsed.size() < 3)
      return "-ERR wrong number of arguments\r\n";

    string key = parsed[1];

    bool keyExists = gStorage.find(key) != gStorage.end();

    Entry &entry = gStorage[key];

    // If key did not exist → initialize list
    if (!keyExists)
    {
      entry.type = ValueType::LIST;
    }

    // Type safety
    if (entry.type != ValueType::LIST)
    {
      return "-WRONGTYPE Operation against a key holding the wrong kind of value\r\n";
    }

    for (int i = 2; i < parsed.size(); i++)
      entry.listValue.push_front(parsed[i]);

    auto &queue = blpopWaiters[key];

    while (!queue.empty() && !entry.listValue.empty())
    {
      BlockedClient bc = queue.front();
      queue.pop_front();

      string val = entry.listValue.front();
      entry.listValue.pop_front();

      string resp = "*2\r\n";
      resp += "$" + to_string(key.size()) + "\r\n" + key + "\r\n";
      resp += "$" + to_string(val.size()) + "\r\n" + val + "\r\n";

      send(bc.fd, resp.c_str(), resp.size(), 0);
      unblock_client(bc.fd);
    }
    return ":" + to_string(entry.listValue.size()) + "\r\n";
  }

  // -------- LLEN --------
  if (cmd == "LLEN")
  {
    if (parsed.size() < 2)
      return "-ERR wrong number of arguments\r\n";

    string key = parsed[1];

    auto it = gStorage.find(key);

    // Key doesn't exist → length 0
    if (it == gStorage.end())
      return ":0\r\n";

    Entry &entry = it->second;

    // Type safety
    if (entry.type != ValueType::LIST)
      return "-WRONGTYPE Operation against a key holding the wrong kind of value\r\n";

    return ":" + to_string(entry.listValue.size()) + "\r\n";
  }

  // -------- LPOP --------
  if (cmd == "LPOP")
  {
    if (parsed.size() < 2)
      return "-ERR wrong number of arguments\r\n";

    string key = parsed[1];

    auto it = gStorage.find(key);

    // -------- Missing key --------
    if (it == gStorage.end())
    {
      if (parsed.size() == 2)
        return "$-1\r\n"; // single pop → NIL
      else
        return "*0\r\n"; // multi pop → empty array
    }

    Entry &entry = it->second;

    if (entry.type != ValueType::LIST)
      return "-WRONGTYPE Operation against a key holding the wrong kind of value\r\n";

    // -------- Single element LPOP --------
    if (parsed.size() == 2)
    {
      if (entry.listValue.empty())
        return "$-1\r\n";

      string val = entry.listValue.front();
      entry.listValue.pop_front();

      return "$" + to_string(val.size()) + "\r\n" +
             val + "\r\n";
    }

    // -------- Multi element LPOP --------
    int count = stoi(parsed[2]);

    if (count <= 0 || entry.listValue.empty())
      return "*0\r\n";

    int k = min(count, (int)entry.listValue.size());

    string response = "*" + to_string(k) + "\r\n";

    for (int i = 0; i < k; i++)
    {
      string val = entry.listValue.front();
      entry.listValue.pop_front();

      response += "$" + to_string(val.size()) + "\r\n" +
                  val + "\r\n";
    }

    return response;
  }

  // -------- BLPOP --------
  if (cmd == "BLPOP")
  {
    if (parsed.size() < 3)
      return "-ERR wrong number of arguments\r\n";

    string key = parsed[1];
    double timeout = stod(parsed[2]);

    auto it = gStorage.find(key);

    if (it != gStorage.end() && it->second.type != ValueType::LIST)
      return "-WRONGTYPE Operation against a key holding the wrong kind of value\r\n";

    // Immediate pop if data exists
    if (it != gStorage.end() &&
        it->second.type == ValueType::LIST &&
        !it->second.listValue.empty())
    {
      string val = it->second.listValue.front();
      it->second.listValue.pop_front();

      string resp = "*2\r\n";
      resp += "$" + to_string(key.size()) + "\r\n" + key + "\r\n";
      resp += "$" + to_string(val.size()) + "\r\n" + val + "\r\n";

      return resp;
    }

    long long expire = -1;
    if (timeout > 0)
      expire = current_time_ms() + (long long)ceil(timeout * 1000);

    blpopWaiters[key].push_back({client_fd, expire});
    mark_client_as_blocked(client_fd);

    return ""; // no response now
  }

  // -------- TYPE --------
  if (cmd == "TYPE")
  {
    if (parsed.size() < 2)
      return "-ERR wrong number of arguments\r\n";

    string key = parsed[1];

    auto it = gStorage.find(key);

    if (it == gStorage.end())
      return "+none\r\n";

    // lazy expiry check
    if (it->second.expiry != -1 &&
        current_time_ms() > it->second.expiry)
    {
      gStorage.erase(it);
      return "+none\r\n";
    }

    if (it->second.type == ValueType::STREAM)
      return "+stream\r\n";

    if (it->second.type == ValueType::STRING)
      return "+string\r\n";

    if (it->second.type == ValueType::LIST)
      return "+list\r\n";

    return "+none\r\n";
  }

  // -------- XADD --------
  if (cmd == "XADD")
  {
    if (parsed.size() < 5 || (parsed.size() - 3) % 2 != 0)
      return "-ERR wrong number of arguments\r\n";

    string key = parsed[1];
    string idStr = parsed[2];

    long long newMs = 0;
    long long newSeq = 0;

    bool autoSeq = false;
    bool autoAll = false;

    if (idStr == "*")
    {
      autoAll = true;
    }
    else
    {
      size_t dashPos = idStr.find('-');
      if (dashPos == string::npos)
        return "-ERR Invalid stream ID format\r\n";

      string msPart = idStr.substr(0, dashPos);   // milliseconds
      string seqPart = idStr.substr(dashPos + 1); // sequence

      newMs = stoll(msPart);

      if (seqPart == "*")
        autoSeq = true;
      else
        newSeq = stoll(seqPart);
    }

    // -------- 0-0 invalid --------
    if (!autoSeq && !autoAll && newMs == 0 && newSeq == 0)
      return "-ERR The ID specified in XADD must be greater than 0-0\r\n";

    // -------- Create stream if not exists --------
    auto it = gStorage.find(key);
    if (it == gStorage.end())
    {
      Entry e;
      e.type = ValueType::STREAM;
      gStorage[key] = e;
    }

    Entry &entry = gStorage[key];

    if (entry.type != ValueType::STREAM)
      return "-WRONGTYPE Operation against a key holding the wrong kind of value\r\n";

    // -------- Generate ID --------
    if (autoAll)
    {
      long long now = current_time_ms();

      if (entry.streamValue.empty())
      {
        newMs = now;
        newSeq = (newMs == 0) ? 1 : 0;
      }
      else
      {
        StreamEntry &last = entry.streamValue.back();

        if (now > last.ms)
        {
          newMs = now;
          newSeq = 0;
        }
        else if (now == last.ms)
        {
          newMs = now;
          newSeq = last.seq + 1;
        }
        else
        {
          newMs = last.ms;
          newSeq = last.seq + 1;
        }
      }
    }
    else if (autoSeq)
    {
      if (entry.streamValue.empty())
      {
        newSeq = (newMs == 0) ? 1 : 0;
      }
      else
      {
        StreamEntry &last = entry.streamValue.back();

        if (newMs < last.ms)
        {
          return "-ERR The ID specified in XADD is equal or smaller than the target stream top item\r\n";
        }
        else if (newMs == last.ms)
        {
          newSeq = last.seq + 1;
        }
        else
        {
          newSeq = (newMs == 0) ? 1 : 0;
        }
      }
    }
    else
    {
      // explicit ID validation
      if (!entry.streamValue.empty())
      {
        StreamEntry &last = entry.streamValue.back();

        if (newMs < last.ms ||
            (newMs == last.ms && newSeq <= last.seq))
        {
          return "-ERR The ID specified in XADD is equal or smaller than the target stream top item\r\n";
        }
      }
    }

    string finalId = to_string(newMs) + "-" + to_string(newSeq);

    // -------- Create entry --------
    StreamEntry se;
    se.ms = newMs;
    se.seq = newSeq;
    se.id = finalId;

    for (int i = 3; i < parsed.size(); i += 2)
      se.fields.push_back({parsed[i], parsed[i + 1]});

    entry.streamValue.push_back(se);

    // for xread block part
    for (int i = 0; i < xreadWaiters.size();)
    {
      auto &bc = xreadWaiters[i];

      if (bc.key != key)
      {
        i++;
        continue;
      }

      if ((newMs > bc.startMs) ||
          (newMs == bc.startMs && newSeq > bc.startSeq))
      {
        string resp;

        resp += "*1\r\n";
        resp += "*2\r\n";

        resp += "$" + to_string(key.size()) + "\r\n";
        resp += key + "\r\n";

        resp += "*1\r\n";
        resp += "*2\r\n";

        resp += "$" + to_string(finalId.size()) + "\r\n";
        resp += finalId + "\r\n";

        resp += "*" + to_string(se.fields.size() * 2) + "\r\n";

        for (auto &kv : se.fields)
        {
          resp += "$" + to_string(kv.first.size()) + "\r\n";
          resp += kv.first + "\r\n";

          resp += "$" + to_string(kv.second.size()) + "\r\n";
          resp += kv.second + "\r\n";
        }

        send(bc.fd, resp.c_str(), resp.size(), 0);

        unblock_client(bc.fd);

        xreadWaiters.erase(xreadWaiters.begin() + i);
      }
      else
      {
        i++;
      }
    }

    // string finalId = to_string(newMs) + "-" + to_string(newSeq);
    return "$" + to_string(finalId.size()) + "\r\n" + finalId + "\r\n";
  }

  // -------- XRANGE --------
  if (cmd == "XRANGE")
  {
    if (parsed.size() < 4)
      return "-ERR wrong number of arguments\r\n";

    string key = parsed[1];
    string startStr = parsed[2];
    string endStr = parsed[3];

    auto it = gStorage.find(key);
    if (it == gStorage.end())
      return "*0\r\n";

    Entry &entry = it->second;

    if (entry.type != ValueType::STREAM)
      return "-WRONGTYPE Operation against a key holding the wrong kind of value\r\n";

    if (entry.streamValue.empty())
      return "*0\r\n";

    auto parseID = [](string id, bool isStart)
    {
      long long ms = 0;
      long long seq = 0;

      // XRANGE start can be "-"
      if (id == "-")
      {
        return pair<long long, long long>(0, 0);
      }

      if (id == "+")
      {
        return pair<long long, long long>(LLONG_MAX, LLONG_MAX);
      }

      size_t dashPos = id.find('-');
      if (dashPos == string::npos)
      {
        ms = stoll(id);
        seq = isStart ? 0 : LLONG_MAX;
      }
      else
      {
        ms = stoll(id.substr(0, dashPos));
        seq = stoll(id.substr(dashPos + 1));
      }

      return pair<long long, long long>(ms, seq);
    };

    auto startPair = parseID(startStr, true);
    long long startMs = startPair.first;
    long long startSeq = startPair.second;

    auto endPair = parseID(endStr, false);
    long long endMs = endPair.first;
    long long endSeq = endPair.second;

    vector<StreamEntry *> results;

    for (auto &se : entry.streamValue)
    {
      bool geStart =
          (se.ms > startMs) ||
          (se.ms == startMs && se.seq >= startSeq);

      bool leEnd =
          (se.ms < endMs) ||
          (se.ms == endMs && se.seq <= endSeq);

      if (geStart && leEnd)
        results.push_back(&se);
    }

    // Build RESP
    string response = "*" + to_string(results.size()) + "\r\n";

    for (auto *se : results)
    {
      response += "*2\r\n";

      // ID
      response += "$" + to_string(se->id.size()) + "\r\n";
      response += se->id + "\r\n";

      // Fields array
      response += "*" + to_string(se->fields.size() * 2) + "\r\n";

      for (auto &kv : se->fields)
      {
        response += "$" + to_string(kv.first.size()) + "\r\n";
        response += kv.first + "\r\n";

        response += "$" + to_string(kv.second.size()) + "\r\n";
        response += kv.second + "\r\n";
      }
    }

    return response;
  }

  // -------- XREAD --------
  if (cmd == "XREAD")
  {

    bool blocking = false;
    long long timeout = 0;

    int idx = 1;

    if (parsed[1] == "BLOCK" || parsed[1] == "block")
    {
      blocking = true;
      timeout = stoll(parsed[2]);
      idx = 3;
    }

    if (parsed[idx] != "STREAMS" && parsed[idx] != "streams")
      return "-ERR wrong number of arguments\r\n";

    int remain = parsed.size() - (idx + 1);

    if (remain % 2 != 0)
      return "-ERR wrong number of arguments\r\n";

    int n = remain / 2;

    vector<string> keys(n);
    vector<string> ids(n);

    for (int i = 0; i < n; i++)
      keys[i] = parsed[idx + 1 + i];

    for (int i = 0; i < n; i++)
      ids[i] = parsed[idx + 1 + n + i];

    vector<string> streams;

    for (int i = 0; i < n; i++)
    {
      string key = keys[i];
      string idStr = ids[i];

      auto it = gStorage.find(key);
      if (it == gStorage.end())
        continue;

      Entry &entry = it->second;

      if (entry.type != ValueType::STREAM)
        continue;

      long long startMs = 0;
      long long startSeq = 0;

      if (idStr == "$")
      {
        if (!entry.streamValue.empty())
        {
          auto &last = entry.streamValue.back();
          startMs = last.ms;
          startSeq = last.seq;
        }
      }
      else
      {
        size_t dash = idStr.find('-');

        try
        {
          if (dash == string::npos)
          {
            startMs = stoll(idStr);
            startSeq = 0;
          }
          else
          {
            startMs = stoll(idStr.substr(0, dash));
            startSeq = stoll(idStr.substr(dash + 1));
          }
        }
        catch (...)
        {
          return "*0\r\n";
        }
      }

      vector<StreamEntry *> results;

      for (auto &se : entry.streamValue)
      {
        if ((se.ms > startMs) ||
            (se.ms == startMs && se.seq > startSeq))
        {
          results.push_back(&se);
        }
      }

      if (results.empty())
        continue;

      string streamResp;

      streamResp += "*2\r\n";

      streamResp += "$" + to_string(key.size()) + "\r\n";
      streamResp += key + "\r\n";

      streamResp += "*" + to_string(results.size()) + "\r\n";

      for (auto *se : results)
      {
        streamResp += "*2\r\n";

        streamResp += "$" + to_string(se->id.size()) + "\r\n";
        streamResp += se->id + "\r\n";

        streamResp += "*" + to_string(se->fields.size() * 2) + "\r\n";

        for (auto &kv : se->fields)
        {
          streamResp += "$" + to_string(kv.first.size()) + "\r\n";
          streamResp += kv.first + "\r\n";

          streamResp += "$" + to_string(kv.second.size()) + "\r\n";
          streamResp += kv.second + "\r\n";
        }
      }

      streams.push_back(streamResp);
    }

    // wait
    if (streams.empty())
    {
      if (blocking)
      {
        long long expire = -1;

        // indefinte blocking for 0
        if (timeout > 0)
          expire = current_time_ms() + timeout;

        for (int i = 0; i < n; i++)
        {
          string key = keys[i];
          string idStr = ids[i];

          long long startMs = 0;
          long long startSeq = 0;

          auto it = gStorage.find(key);

          if (idStr == "$")
          {
            if (it != gStorage.end() &&
                it->second.type == ValueType::STREAM &&
                !it->second.streamValue.empty())
            {
              auto &last = it->second.streamValue.back();
              startMs = last.ms;
              startSeq = last.seq;
            }
            else
            {
              startMs = 0;
              startSeq = 0;
            }
          }
          else
          {
            size_t dash = idStr.find('-');

            if (dash == string::npos)
            {
              startMs = stoll(idStr);
              startSeq = 0;
            }
            else
            {
              startMs = stoll(idStr.substr(0, dash));
              startSeq = stoll(idStr.substr(dash + 1));
            }
          }

          xreadWaiters.push_back({client_fd,
                                  key,
                                  startMs,
                                  startSeq,
                                  expire});
        }

        mark_client_as_blocked(client_fd);

        return "";
      }

      return "*0\r\n";
    }

    string response = "*" + to_string(streams.size()) + "\r\n";

    for (auto &s : streams)
      response += s;

    return response;
  }

  // -------- INCR --------
  if (cmd == "INCR")
  {
    if (parsed.size() < 2)
      return "-ERR wrong number of arguments\r\n";

    string key = parsed[1];

    auto it = gStorage.find(key);

    // -------- Key does not exist --------
    if (it == gStorage.end())
    {
      Entry e;
      e.type = ValueType::STRING;
      e.strValue = "1";

      gStorage[key] = e;

      return ":1\r\n";
    }

    Entry &entry = it->second;

    // -- -- -- --Wrong type-- -- -- --
    if (entry.type != ValueType::STRING)
      return "-WRONGTYPE Operation against a key holding the wrong kind of value\r\n";

    long long val;

    try
    {
      val = stoll(entry.strValue);
    }
    catch (...)
    {
      return "-ERR value is not an integer or out of range\r\n";
    }

    val++;

    entry.strValue = to_string(val);

    return ":" + to_string(val) + "\r\n";
  }

  // -------- MULTI --------
  if (cmd == "MULTI")
  {
    inTransaction[client_fd] = true;
    transactionQueue[client_fd].clear();
    return "+OK\r\n";
  }

  // -------- EXEC --------
  if (cmd == "EXEC")
  {
    if (!inTransaction[client_fd])
      return "-ERR EXEC without MULTI\r\n";

    auto &queue = transactionQueue[client_fd];

    string response = "*" + to_string(queue.size()) + "\r\n";

    inTransaction[client_fd] = false;

    for (auto &cmdParsed : queue)
    {
      string r = handle_command(cmdParsed, client_fd);

      if (r.empty())
        r = "$-1\r\n";

      response += r;
    }

    queue.clear();

    return response;
  }

  // -------- DISCARD --------
  if (cmd == "DISCARD")
  {
    if (!inTransaction[client_fd])
      return "-ERR DISCARD without MULTI\r\n";

    transactionQueue[client_fd].clear();
    inTransaction[client_fd] = false;

    return "+OK\r\n";
  }

  // -------- INFO --------
  if (cmd == "INFO") // information about the server here only the replication part
  {
    string section = "";

    if (parsed.size() >= 2)
    {
      section = parsed[1];
      transform(section.begin(), section.end(), section.begin(), ::tolower);
    }

    if (section == "replication")
    {
      string info;

      info += "# Replication\r\n";
      if (isReplica)
        info += "role:slave\r\n";
      else
        info += "role:master\r\n";
      info += "master_replid:" + masterReplId + "\r\n";
      info += "master_repl_offset:" + to_string(masterReplOffset) + "\r\n";

      return "$" + to_string(info.size()) + "\r\n" + info + "\r\n";
    }

    return "$0\r\n\r\n";
  }

  // -------- PSYNC --------
  if (cmd == "PSYNC")
  {
    string resp = "+FULLRESYNC " + masterReplId + " 0\r\n";

    send(client_fd, resp.c_str(), resp.size(), 0);

    string header = "$" + to_string(empty_rdb.size()) + "\r\n";
    send(client_fd, header.c_str(), header.size(), 0);
    send(client_fd, empty_rdb.c_str(), empty_rdb.size(), 0);

    replicas.push_back(client_fd); // remember the tcp connection of replicas to master which is used for command propagation

    return "";
  }

  // -------- WAIT --------
  if (cmd == "WAIT")
  {
    if (parsed.size() < 3)
      return "-ERR wrong number of arguments\r\n";

    int numreplicas = stoi(parsed[1]);
    long long timeout = stoll(parsed[2]);

    if (replicas.empty())
      return ":0\r\n";

    // If no write commands have been sent yet, all replicas are considered up-to-date
    if (masterReplOffset == 0)
      return ":" + to_string(replicas.size()) + "\r\n";

    int count = 0;
    for (int r_fd : replicas)
    {
      if (replica_offsets[r_fd] >= masterReplOffset)
        count++;
    }

    // If enough replicas already acknowledged this offset, return immediately
    if (count >= numreplicas)
      return ":" + to_string(count) + "\r\n";

    // Otherwise, broadcast GETACK to all replicas
    string getack = "*3\r\n$8\r\nREPLCONF\r\n$6\r\nGETACK\r\n$1\r\n*\r\n";
    for (int r_fd : replicas)
    {
      send(r_fd, getack.c_str(), getack.size(), 0);
    }

    long long expire = (timeout == 0) ? -1 : current_time_ms() + timeout;
    waitWaiters.push_back({client_fd, numreplicas, masterReplOffset, expire});
    mark_client_as_blocked(client_fd);

    return ""; // Block client
  }

  // -------- REPLCONF --------
  if (cmd == "REPLCONF")
  {
    if (parsed.size() >= 3)
    {
      string sub = parsed[1];
      transform(sub.begin(), sub.end(), sub.begin(), ::toupper);

      // Handle ACK received from a replica
      if (sub == "ACK")
      {
        long long offset = stoll(parsed[2]);
        replica_offsets[client_fd] = offset;

        // Check if this unblocks any waiting clients
        for (int i = 0; i < waitWaiters.size();)
        {
          auto &w = waitWaiters[i];
          int c = 0;
          for (int r_fd : replicas)
          {
            if (replica_offsets[r_fd] >= w.targetOffset)
              c++;
          }

          if (c >= w.numreplicas)
          {
            string resp = ":" + to_string(c) + "\r\n";
            send(w.fd, resp.c_str(), resp.size(), 0);
            unblock_client(w.fd);
            waitWaiters.erase(waitWaiters.begin() + i);
          }
          else
          {
            i++;
          }
        }
        return ""; // Silently process ACKs, do not send +OK
      }
    }
    return "+OK\r\n";
  }

  // -------- CONFIG --------
  if (cmd == "CONFIG")
  {
    if (parsed.size() < 3)
      return "-ERR wrong number of arguments\r\n";

    string subcmd = parsed[1];
    transform(subcmd.begin(), subcmd.end(), subcmd.begin(), ::toupper);

    if (subcmd == "GET")
    {
      string param = parsed[2]; // e.g., "dir" or "dbfilename"
      string val = "";

      if (param == "dir")
      {
        val = config_dir;
      }
      else if (param == "dbfilename")
      {
        val = config_dbfilename;
      }

      // Build a RESP array with 2 elements: the parameter name and its value
      string resp = "*2\r\n";
      resp += "$" + to_string(param.size()) + "\r\n" + param + "\r\n";
      resp += "$" + to_string(val.size()) + "\r\n" + val + "\r\n";

      return resp;
    }
  }

  // -------- KEYS --------
  if (cmd == "KEYS")
  {
    if (parsed.size() < 2)
      return "-ERR wrong number of arguments\r\n";

    string pattern = parsed[1];

    if (pattern == "*")
    {
      vector<string> valid_keys;
      long long now = current_time_ms();

      // Collect all keys that haven't expired
      for (auto const &[key, entry] : gStorage)
      {
        if (entry.expiry == -1 || now <= entry.expiry)
        {
          valid_keys.push_back(key);
        }
      }

      // Build the RESP array response
      string response = "*" + to_string(valid_keys.size()) + "\r\n";
      for (const string &k : valid_keys)
      {
        response += "$" + to_string(k.size()) + "\r\n" + k + "\r\n";
      }

      return response;
    }
    return "*0\r\n";
  }

  // -------- SUBSCRIBE --------
  if (cmd == "SUBSCRIBE")
  {
    if (parsed.size() < 2)
      return "-ERR wrong number of arguments\r\n";

    string response = "";

    // A client can subscribe to multiple channels in one command
    for (int i = 1; i < parsed.size(); i++)
    {
      string channel = parsed[i];

      // Add the channel to this specific client's subscription set
      client_subscriptions[client_fd].insert(channel);

      // Get the total number of channels this client is currently subscribed to
      int count = client_subscriptions[client_fd].size();

      // Build the RESP array: ["subscribe", channel_name, total_subscriptions]
      response += "*3\r\n";
      response += "$9\r\nsubscribe\r\n";
      response += "$" + to_string(channel.size()) + "\r\n" + channel + "\r\n";
      response += ":" + to_string(count) + "\r\n";
    }

    return response;
  }

  // -------- PUBLISH --------
  if (cmd == "PUBLISH")
  {
    if (parsed.size() < 3)
      return "-ERR wrong number of arguments\r\n";

    string channel = parsed[1];
    string message = parsed[2]; // We'll use this in the next stage!

    int count = 0;

    // Pre-calculate the RESP array we need to send to all subscribers
    string delivery_msg = "*3\r\n";
    delivery_msg += "$7\r\nmessage\r\n";
    delivery_msg += "$" + to_string(channel.size()) + "\r\n" + channel + "\r\n";
    delivery_msg += "$" + to_string(message.size()) + "\r\n" + message + "\r\n";

    // Iterate through all connected clients and their subscription sets
    for (auto const &[fd, channels] : client_subscriptions)
    {
      // If this client's set contains the target channel, increment our count
      if (channels.count(channel) > 0)
      {
        count++;
        // Deliver the message directly to the subscribed client's socket
        send(fd, delivery_msg.c_str(), delivery_msg.size(), 0);
      }
    }

    // Return the count as a RESP integer
    return ":" + to_string(count) + "\r\n";
  }

  // -------- UNSUBSCRIBE --------
  if (cmd == "UNSUBSCRIBE")
  {
    if (parsed.size() < 2)
      return "-ERR wrong number of arguments\r\n";

    string response = "";

    // A client can unsubscribe from multiple channels in one command
    for (int i = 1; i < parsed.size(); i++)
    {
      string channel = parsed[i];

      // Remove the channel from this specific client's subscription set
      // (If it doesn't exist, erase() safely does nothing)
      client_subscriptions[client_fd].erase(channel);

      // Get the updated number of channels this client is subscribed to
      int count = client_subscriptions[client_fd].size();

      // Build the RESP array: ["unsubscribe", channel_name, remaining_subscriptions]
      response += "*3\r\n";
      response += "$11\r\nunsubscribe\r\n";
      response += "$" + to_string(channel.size()) + "\r\n" + channel + "\r\n";
      response += ":" + to_string(count) + "\r\n";
    }

    return response;
  }

  // -------- ZADD --------
  if (cmd == "ZADD")
  {
    if (parsed.size() < 4)
      return "-ERR wrong number of arguments\r\n";

    string key = parsed[1];

    // Create the ZSET if it doesn't exist
    auto it = gStorage.find(key);
    if (it == gStorage.end())
    {
      Entry e;
      e.type = ValueType::ZSET;
      gStorage[key] = e;
      it = gStorage.find(key);
    }
    else if (it->second.type != ValueType::ZSET)
    {
      return "-WRONGTYPE Operation against a key holding the wrong kind of value\r\n";
    }

    Entry &entry = it->second;
    int added = 0;

    // Loop through all score/member pairs
    for (int i = 2; i < parsed.size(); i += 2)
    {
      if (i + 1 >= parsed.size())
        break; // Safety bounds check

      double score;
      try
      {
        score = stod(parsed[i]); // Parse the float/double
      }
      catch (...)
      {
        return "-ERR value is not a valid float\r\n";
      }
      string member = parsed[i + 1];

      // heck if the member already exists
      if (entry.zsetMemberMap.count(member))
      {
        double old_score = entry.zsetMemberMap[member];
        // If the score changed, update both our map and our sorted set
        if (old_score != score)
        {
          entry.zsetScoreMap.erase({old_score, member});
          entry.zsetScoreMap.insert({score, member});
          entry.zsetMemberMap[member] = score;
        }
        // Notice we DO NOT increment 'added' if the member already existed
      }
      else
      {
        // New member! Insert into both structures and increment count
        entry.zsetScoreMap.insert({score, member});
        entry.zsetMemberMap[member] = score;
        added++;
      }
    }

    // Return the number of newly added elements as a RESP integer
    return ":" + to_string(added) + "\r\n";
  }

  // -------- ZRANK --------
  if (cmd == "ZRANK")
  {
    if (parsed.size() < 3)
      return "-ERR wrong number of arguments\r\n";

    string key = parsed[1];
    string member = parsed[2];

    auto it = gStorage.find(key);

    //  If key doesn't exist, return Null Bulk String
    if (it == gStorage.end())
    {
      return "$-1\r\n";
    }

    Entry &entry = it->second;

    // Type safety check
    if (entry.type != ValueType::ZSET)
      return "-WRONGTYPE Operation against a key holding the wrong kind of value\r\n";

    // If the member doesn't exist in the set, return Null Bulk String
    if (entry.zsetMemberMap.find(member) == entry.zsetMemberMap.end())
    {
      return "$-1\r\n";
    }

    //  Member exists! Grab its exact score
    double score = entry.zsetMemberMap[member];

    //  Find where this {score, member} pair sits in our perfectly sorted set
    auto set_it = entry.zsetScoreMap.find({score, member});

    //  Calculate the 0-based index (rank) by measuring the distance from the start
    int rank = distance(entry.zsetScoreMap.begin(), set_it);

    // Return the rank as a RESP integer
    return ":" + to_string(rank) + "\r\n";
  }

  // -------- ZRANGE --------
  if (cmd == "ZRANGE")
  {
    if (parsed.size() < 4)
      return "-ERR wrong number of arguments\r\n";

    string key = parsed[1];
    int start = stoi(parsed[2]);
    int stop = stoi(parsed[3]);

    auto it = gStorage.find(key);

    // If key doesn't exist, return empty array
    if (it == gStorage.end())
    {
      return "*0\r\n";
    }

    Entry &entry = it->second;

    if (entry.type != ValueType::ZSET)
      return "-WRONGTYPE Operation against a key holding the wrong kind of value\r\n";

    int n = entry.zsetScoreMap.size();

    // Safety check for empty set
    if (n == 0)
      return "*0\r\n";

    // Handle negative indices
    if (start < 0)
      start = n + start;
    if (stop < 0)
      stop = n + stop;

    // Clamp negative out_f_bounds to 0
    if (start < 0)
      start = 0;
    if (stop < 0)
      stop = 0;

    // Apply standard upper-bounds rules
    if (start >= n)
      return "*0\r\n";
    if (stop >= n)
      stop = n - 1;
    if (start > stop)
      return "*0\r\n";

    // Jump to the start index
    auto set_it = entry.zsetScoreMap.begin();
    advance(set_it, start);

    // Calculate how many elements we need to read
    int count = stop - start + 1;

    // Build the RESP array
    string response = "*" + to_string(count) + "\r\n";

    for (int i = 0; i < count; i++)
    {
      string member = set_it->second; // .second is the member string
      response += "$" + to_string(member.size()) + "\r\n" + member + "\r\n";
      set_it++; // Move to the next element
    }

    return response;
  }

  // -------- ZCARD --------
  if (cmd == "ZCARD")
  {
    if (parsed.size() < 2)
      return "-ERR wrong number of arguments\r\n";

    string key = parsed[1];

    auto it = gStorage.find(key);

    // If key doesn't exist, cardinality is 0
    if (it == gStorage.end())
    {
      return ":0\r\n";
    }

    Entry &entry = it->second;

    // Type safety check
    if (entry.type != ValueType::ZSET)
      return "-WRONGTYPE Operation against a key holding the wrong kind of value\r\n";

    // Get the size and return as a RESP integer
    int size = entry.zsetMemberMap.size();

    return ":" + to_string(size) + "\r\n";
  }

  // -------- ZSCORE --------
  if (cmd == "ZSCORE")
  {
    if (parsed.size() < 3)
      return "-ERR wrong number of arguments\r\n";

    string key = parsed[1];
    string member = parsed[2];

    auto it = gStorage.find(key);

    // If key doesn't exist, return Null Bulk String
    if (it == gStorage.end())
    {
      return "$-1\r\n";
    }

    Entry &entry = it->second;

    // Type safety check
    if (entry.type != ValueType::ZSET)
      return "-WRONGTYPE Operation against a key holding the wrong kind of value\r\n";

    // If member doesn't exist, return Null Bulk String
    if (entry.zsetMemberMap.find(member) == entry.zsetMemberMap.end())
    {
      return "$-1\r\n";
    }

    // Get the score
    double score = entry.zsetMemberMap[member];

    // Format the double with maximum 64-bit precision (17 digits)
    // ostringstream automatically drops useless trailing zeros!
    ostringstream oss;
    oss << setprecision(17) << score;
    string score_str = oss.str();

    //  Return as a RESP bulk string
    return "$" + to_string(score_str.size()) + "\r\n" + score_str + "\r\n";
  }

  // -------- ZREM --------
  if (cmd == "ZREM")
  {
    if (parsed.size() < 3)
      return "-ERR wrong number of arguments\r\n";

    string key = parsed[1];

    auto it = gStorage.find(key);

    // If key doesn't exist, 0 members were removed
    if (it == gStorage.end())
    {
      return ":0\r\n";
    }

    Entry &entry = it->second;

    // Type safety check
    if (entry.type != ValueType::ZSET)
      return "-WRONGTYPE Operation against a key holding the wrong kind of value\r\n";

    int removed = 0;

    // Loop through all provided members and remove them
    for (int i = 2; i < parsed.size(); i++)
    {
      string member = parsed[i];

      // Check if the member actually exists in our ZSET
      auto mem_it = entry.zsetMemberMap.find(member);
      if (mem_it != entry.zsetMemberMap.end())
      {
        double score = mem_it->second;

        // Remove from the sorted set (O(log N))
        entry.zsetScoreMap.erase({score, member});

        // Remove from the hash map (O(1))
        entry.zsetMemberMap.erase(mem_it);

        removed++;
      }
    }

    // Return the total number of removed elements as a RESP integer
    return ":" + to_string(removed) + "\r\n";
  }

  // -------- GEOADD --------
  if (cmd == "GEOADD")
  {
    if (parsed.size() < 5 || (parsed.size() - 2) % 3 != 0)
      return "-ERR wrong number of arguments for 'geoadd' command\r\n";

    string key = parsed[1];

    // 1. Create the ZSET if it doesn't exist
    auto it = gStorage.find(key);
    if (it == gStorage.end())
    {
      Entry e;
      e.type = ValueType::ZSET;
      gStorage[key] = e;
      it = gStorage.find(key);
    }
    else if (it->second.type != ValueType::ZSET)
    {
      return "-WRONGTYPE Operation against a key holding the wrong kind of value\r\n";
    }

    Entry &entry = it->second;
    int added = 0;

    // Loop through each (longitude, latitude, member) triplet
    for (int i = 2; i < parsed.size(); i += 3)
    {
      double lon, lat;
      try
      {
        lon = stod(parsed[i]);     // Longitude
        lat = stod(parsed[i + 1]); // Latitude
      }
      catch (...)
      {
        return "-ERR value is not a valid float\r\n";
      }

      // Validate bounds based on EPSG:3857 limits
      if (lon < -180.0 || lon > 180.0 || lat < -85.05112878 || lat > 85.05112878)
      {
        return "-ERR invalid longitude,latitude pair " + parsed[i] + "," + parsed[i + 1] + "\r\n";
      }

      string member = parsed[i + 2];

      // Calculate the 52-bit Geohash and store it as our double score
      // (A standard double has 53 bits of precision, so this fits perfectly without loss)
      double score = (double)encode(lat, lon);

      // 3. Insert into the ZSET (Using the exact same logic as ZADD)
      if (entry.zsetMemberMap.count(member))
      {
        double old_score = entry.zsetMemberMap[member];
        // If the score changed, update both our map and our sorted set
        if (old_score != score)
        {
          entry.zsetScoreMap.erase({old_score, member});
          entry.zsetScoreMap.insert({score, member});
          entry.zsetMemberMap[member] = score;
        }
        // DO NOT increment added if the member already existed
      }
      else
      {
        // New member Insert into both structures and increment count
        entry.zsetScoreMap.insert({score, member});
        entry.zsetMemberMap[member] = score;
        added++;
      }
    }

    // Return the number of newly added elements as a RESP integer
    return ":" + to_string(added) + "\r\n";
  }

  // -------- GEOPOS --------
  if (cmd == "GEOPOS")
  {
    if (parsed.size() < 3)
      return "-ERR wrong number of arguments\r\n";

    string key = parsed[1];
    int num_members = parsed.size() - 2;

    // The response is always an array matching the number of requested members
    string response = "*" + to_string(num_members) + "\r\n";

    auto it = gStorage.find(key);

    // If the key doesn't exist, return an array of Null Arrays
    if (it == gStorage.end())
    {
      for (int i = 0; i < num_members; i++)
      {
        response += "*-1\r\n";
      }
      return response;
    }

    Entry &entry = it->second;

    // Type safety check
    if (entry.type != ValueType::ZSET)
      return "-WRONGTYPE Operation against a key holding the wrong kind of value\r\n";

    // Loop through each requested member
    for (int i = 2; i < parsed.size(); i++)
    {
      string member = parsed[i];

      // If member exists, decode the actual coordinates!
      if (entry.zsetMemberMap.count(member))
      {
        double score = entry.zsetMemberMap[member];

        // Cast the double score back to our 52-bit integer and decode
        Coordinates coords = decode(static_cast<uint64_t>(score));

        // Format coordinates with high precision to satisfy the tester
        ostringstream lon_oss, lat_oss;
        lon_oss << setprecision(17) << coords.longitude;
        lat_oss << setprecision(17) << coords.latitude;

        string lon_str = lon_oss.str();
        string lat_str = lat_oss.str();

        // Build the RESP array for this specific location
        response += "*2\r\n";
        response += "$" + to_string(lon_str.size()) + "\r\n" + lon_str + "\r\n";
        response += "$" + to_string(lat_str.size()) + "\r\n" + lat_str + "\r\n";
      }
      // If member is missing, return a Null Array
      else
      {
        response += "*-1\r\n";
      }
    }
    return response;
  }

  // -------- GEODIST --------
  if (cmd == "GEODIST")
  {
    if (parsed.size() < 4)
      return "-ERR wrong number of arguments\r\n";

    string key = parsed[1];
    string m1 = parsed[2];
    string m2 = parsed[3];

    auto it = gStorage.find(key);

    // If the key doesn't exist, return a Null Bulk String
    if (it == gStorage.end())
      return "$-1\r\n";

    Entry &entry = it->second;
    if (entry.type != ValueType::ZSET)
      return "-WRONGTYPE Operation against a key holding the wrong kind of value\r\n";

    // If either member doesn't exist in the set, return a Null Bulk String
    if (entry.zsetMemberMap.find(m1) == entry.zsetMemberMap.end() ||
        entry.zsetMemberMap.find(m2) == entry.zsetMemberMap.end())
    {
      return "$-1\r\n";
    }

    // Get the scores (the 52-bit Geohash integers)
    double score1 = entry.zsetMemberMap[m1];
    double score2 = entry.zsetMemberMap[m2];

    //  Decode the scores back into approximate coordinates
    Coordinates c1 = decode(static_cast<uint64_t>(score1));
    Coordinates c2 = decode(static_cast<uint64_t>(score2));

    //--------Haversine Formula----------
    const double EARTH_RADIUS = 6372797.560856; // Exact value required by Redis
    const double PI = 3.14159265358979323846;   // Safest way to ensure M_PI compiles

    // Convert degrees to radians
    double lat1 = c1.latitude * PI / 180.0;
    double lon1 = c1.longitude * PI / 180.0;
    double lat2 = c2.latitude * PI / 180.0;
    double lon2 = c2.longitude * PI / 180.0;

    double dlat = lat2 - lat1;
    double dlon = lon2 - lon1;

    // Calculate Distance
    double a = sin(dlat / 2.0) * sin(dlat / 2.0) +
               cos(lat1) * cos(lat2) * sin(dlon / 2.0) * sin(dlon / 2.0);
    double c_val = 2.0 * asin(sqrt(a));
    double distance = EARTH_RADIUS * c_val;

    // Format to a RESP bulk string (safely locked to 4 decimal places)
    ostringstream oss;
    oss << fixed << setprecision(4) << distance;
    string dist_str = oss.str();

    return "$" + to_string(dist_str.size()) + "\r\n" + dist_str + "\r\n";
  }

  // -------- GEOSEARCH --------
  if (cmd == "GEOSEARCH")
  {
    if (parsed.size() < 8)
      return "-ERR wrong number of arguments\r\n";

    string key = parsed[1];
    double target_lon = 0, target_lat = 0;
    double radius = 0;
    string unit = "m";

    // 1. Flexibly parse the arguments (FROMLONLAT and BYRADIUS could be in any order)
    for (int i = 2; i < parsed.size(); i++)
    {
      string token = parsed[i];
      transform(token.begin(), token.end(), token.begin(), ::toupper);

      if (token == "FROMLONLAT" && i + 2 < parsed.size())
      {
        target_lon = stod(parsed[i + 1]);
        target_lat = stod(parsed[i + 2]);
        i += 2;
      }
      else if (token == "BYRADIUS" && i + 2 < parsed.size())
      {
        radius = stod(parsed[i + 1]);
        string u = parsed[i + 2];
        transform(u.begin(), u.end(), u.begin(), ::tolower);
        unit = u;
        i += 2;
      }
    }

    // Convert the search radius to meters
    double radius_m = radius;
    if (unit == "km")
      radius_m *= 1000.0;
    else if (unit == "mi")
      radius_m *= 1609.34;
    else if (unit == "ft")
      radius_m *= 0.3048;

    auto it = gStorage.find(key);

    // If key doesn't exist, return empty array
    if (it == gStorage.end())
      return "*0\r\n";

    Entry &entry = it->second;
    if (entry.type != ValueType::ZSET)
      return "-WRONGTYPE Operation against a key holding the wrong kind of value\r\n";

    vector<string> results;

    const double EARTH_RADIUS = 6372797.560856;
    const double PI = 3.14159265358979323846;

    double lat1 = target_lat * PI / 180.0;
    double lon1 = target_lon * PI / 180.0;

    // Scan all members and check their distance
    for (auto const &[member, score] : entry.zsetMemberMap)
    {
      // Decode the 52-bit Geohash integer back to approximate coordinates
      Coordinates c = decode(static_cast<uint64_t>(score));

      double lat2 = c.latitude * PI / 180.0;
      double lon2 = c.longitude * PI / 180.0;

      double dlat = lat2 - lat1;
      double dlon = lon2 - lon1;

      // Haversine Formula
      double a = sin(dlat / 2.0) * sin(dlat / 2.0) +
                 cos(lat1) * cos(lat2) * sin(dlon / 2.0) * sin(dlon / 2.0);
      double c_val = 2.0 * asin(sqrt(a));
      double distance = EARTH_RADIUS * c_val;

      // If within radius, it's a match!
      if (distance <= radius_m)
      {
        results.push_back(member);
      }
    }

    // Build and return the RESP array of matched members
    string response = "*" + to_string(results.size()) + "\r\n";
    for (const string &member : results)
    {
      response += "$" + to_string(member.size()) + "\r\n" + member + "\r\n";
    }

    return response;
  }

  // -------- ACL --------
  if (cmd == "ACL")
  {
    if (parsed.size() < 2)
      return "-ERR wrong number of arguments for 'acl' command\r\n";

    string subcmd = parsed[1];
    transform(subcmd.begin(), subcmd.end(), subcmd.begin(), ::toupper);

    // Initialize "default" user if it doesn't exist yet
    if (gAclUsers.find("default") == gAclUsers.end())
    {
      gAclUsers["default"] = AclUser();
    }

    // WHOAMI
    if (subcmd == "WHOAMI")
    {
      string uname = client_states[client_fd].username;
      return "$" + to_string(uname.size()) + "\r\n" + uname + "\r\n";
    }
    //SETUSER
    else if (subcmd == "SETUSER")
    {
      if (parsed.size() < 3)
        return "-ERR wrong number of arguments for 'acl|setuser' command\r\n";

      string username = parsed[2];

      //Create the user if they don't exist
      if (gAclUsers.find(username) == gAclUsers.end())
      {
        gAclUsers[username] = AclUser();
      }

      AclUser &user = gAclUsers[username];

      // Loop through all provided rules (e.g., ">mypassword")
      for (int i = 3; i < parsed.size(); i++)
      {
        string rule = parsed[i];

        // If the rule starts with '>', it's a password addition!
        if (rule.size() > 0 && rule[0] == '>')
        {
          string raw_pass = rule.substr(1);
          string hash = compute_sha256(raw_pass);

          user.passwords.push_back(hash);
          user.nopass = false; // Security protocol: Remove the nopass flag
        }
      }

      return "+OK\r\n";
    }
    //GETUSER
    else if (subcmd == "GETUSER")
    {
      if (parsed.size() < 3)
        return "-ERR wrong number of arguments for 'acl|getuser' command\r\n";

      string username = parsed[2];

      // If user doesn't exist, return Null Bulk String
      if (gAclUsers.find(username) == gAclUsers.end())
      {
        return "$-1\r\n";
      }

      AclUser &user = gAclUsers[username];

      // Dynamically build the flags array
      string flags_resp = user.nopass ? "*1\r\n$6\r\nnopass\r\n" : "*0\r\n";

      // Dynamically build the passwords array
      string pass_resp = "*" + to_string(user.passwords.size()) + "\r\n";
      for (const string &p : user.passwords)
      {
        pass_resp += "$" + to_string(p.size()) + "\r\n" + p + "\r\n";
      }

      // Stitch it all together into the master 4-item array
      string resp = "*4\r\n";
      resp += "$5\r\nflags\r\n" + flags_resp;
      resp += "$9\r\npasswords\r\n" + pass_resp;

      return resp;
    }

    string original_subcmd = parsed[1];
    return "-ERR Unknown subcommand or wrong number of arguments for 'ACL " + original_subcmd + "'\r\n";
  }

  // -------- AUTH --------
  if (cmd == "AUTH")
  {
    if (parsed.size() < 2)
      return "-ERR wrong number of arguments for 'auth' command\r\n";

    string username;
    string password;

    // Handle both modern `AUTH username password` and legacy `AUTH password`
    if (parsed.size() == 2)
    {
      username = "default";
      password = parsed[1];
    }
    else
    {
      username = parsed[1];
      password = parsed[2];
    }

    // Initialize "default" user if they haven't been created yet
    if (gAclUsers.find("default") == gAclUsers.end())
    {
      gAclUsers["default"] = AclUser();
    }

    // Check if the user exists
    auto it = gAclUsers.find(username);
    if (it == gAclUsers.end())
    {
      return "-WRONGPASS invalid username-password pair or user is disabled.\r\n";
    }

    AclUser &user = it->second;

    // If the user has 'nopass' active, any password succeeds
    if (user.nopass)
    {
      return "+OK\r\n";
    }

    // Hash the provided password and see if it matches any saved hashes
    string hashed_pass = compute_sha256(password);
    bool match_found = false;

    for (const string &stored_hash : user.passwords)
    {
      if (stored_hash == hashed_pass)
      {
        match_found = true;
        break;
      }
    }

    if (match_found || user.nopass)
    {
      client_states[client_fd].is_authenticated = true;
      client_states[client_fd].username = username;
      return "+OK\r\n";
    }
    else
    {
      return "-WRONGPASS invalid username-password pair or user is disabled.\r\n";
    }
  }

  return "-ERR unknown command '" + cmd + "'\r\n";
}

// once you got the masterport  then replica connect to server (create socket then connect and respond to PING")
int connect_to_master()
{
  int sock = socket(AF_INET, SOCK_STREAM, 0);
  if (sock < 0)
    return -1;

  sockaddr_in master_addr{};
  master_addr.sin_family = AF_INET;
  master_addr.sin_port = htons(masterPort);

  inet_pton(AF_INET, masterHost.c_str(), &master_addr.sin_addr);

  if (connect(sock, (sockaddr *)&master_addr, sizeof(master_addr)) < 0)
  {
    close(sock);
    return -1;
  }
  return sock;
}

// --------PROCESS_MASTER_COMMAND---------
void process_master_commands()
{
  while (true)
  {
    if (masterBuffer.empty() || masterBuffer[0] != '*')
      break;

    size_t pos = 1;
    string numStr;

    while (pos < masterBuffer.size() && masterBuffer[pos] != '\r')
      numStr += masterBuffer[pos++];

    if (pos + 1 >= masterBuffer.size())
      break;

    int num = stoi(numStr);
    pos += 2;

    vector<string> parsed;
    bool complete = true;

    for (int i = 0; i < num; i++)
    {
      if (pos >= masterBuffer.size() || masterBuffer[pos] != '$')
      {
        complete = false;
        break;
      }

      pos++;

      string lenStr;
      while (pos < masterBuffer.size() && masterBuffer[pos] != '\r')
        lenStr += masterBuffer[pos++];

      if (pos + 1 >= masterBuffer.size())
      {
        complete = false;
        break;
      }

      int len = stoi(lenStr);
      pos += 2;

      if (pos + len + 2 > masterBuffer.size())
      {
        complete = false;
        break;
      }

      parsed.push_back(masterBuffer.substr(pos, len));
      pos += len + 2;
    }

    if (!complete)
      break;

    cerr << "Replica executing: ";
    for (auto &x : parsed)
      cerr << x << " ";
    cerr << endl;

    // acknoweledgement that the replica is in sync with the master
    string cmd = parsed[0];
    transform(cmd.begin(), cmd.end(), cmd.begin(), ::toupper);

    if (cmd == "REPLCONF" && parsed.size() >= 3)
    {
      string sub = parsed[1];
      transform(sub.begin(), sub.end(), sub.begin(), ::toupper);

      if (sub == "GETACK")
      {
        //  Convert current offset to string
        string offset_str = to_string(masterReplOffset);

        // Build the dynamic RESP array with the actual offset
        string resp = "*3\r\n$8\r\nREPLCONF\r\n$3\r\nACK\r\n$" +
                      to_string(offset_str.size()) + "\r\n" +
                      offset_str + "\r\n";

        send(master_fd, resp.c_str(), resp.size(), 0);
      }
    }
    else
    {
      // process propagated commands silently
      handle_command(parsed, master_fd);
    }

    // Increment the offset by 'pos' (the exact byte length of the command we just processed)
    //  This happens AFTER sending the GETACK response, strictly following the rules!
    masterReplOffset += pos;

    masterBuffer.erase(0, pos);
  }
}

// ================= RDB PARSER =================

uint8_t read_byte(ifstream &f)
{
  char c;
  f.read(&c, 1);
  return (uint8_t)c;
}

pair<int, bool> parse_length(ifstream &f)
{
  uint8_t byte = read_byte(f);
  int type = (byte & 0xC0) >> 6; // Get the first two bits

  if (type == 0) // 00: The next 6 bits represent the length
  {
    return {byte & 0x3F, false};
  }
  else if (type == 1) // 01: Read one more byte. 14 bits represent length
  {
    uint8_t next = read_byte(f);
    return {((byte & 0x3F) << 8) | next, false};
  }
  else if (type == 2) // 10: Discard 6 bits, read next 4 bytes as big-endian
  {
    uint32_t len = ((uint32_t)read_byte(f) << 24) |
                   ((uint32_t)read_byte(f) << 16) |
                   ((uint32_t)read_byte(f) << 8) |
                   (uint32_t)read_byte(f);
    return {len, false};
  }
  else // 11: Special string encoding
  {
    return {byte & 0x3F, true};
  }
}

string parse_string(ifstream &f)
{
  auto [len, is_special] = parse_length(f);

  if (is_special)
  {
    if (len == 0) // 8-bit integer
    {
      int8_t val;
      f.read((char *)&val, 1);
      return to_string(val);
    }
    else if (len == 1) // 16-bit integer (little endian)
    {
      int16_t val;
      f.read((char *)&val, 2);
      return to_string(val);
    }
    else if (len == 2) // 32-bit integer (little endian)
    {
      int32_t val;
      f.read((char *)&val, 4);
      return to_string(val);
    }
  }

  // Normal string
  string s(len, '\0');
  f.read(&s[0], len);
  return s;
}

void load_rdb_file()
{
  if (config_dir.empty() || config_dbfilename.empty())
    return;

  string path = config_dir + "/" + config_dbfilename;
  ifstream f(path, ios::binary);

  if (!f.is_open())
    return; // File doesn't exist yet, start empty

  // Skip the 9-byte "REDIS0011" header
  f.seekg(9);

  while (f.peek() != EOF)
  {
    uint8_t op = read_byte(f);

    if (op == 0xFF) // End of file
      break;

    if (op == 0xFA) // Metadata subsection
    {
      parse_string(f); // key
      parse_string(f); // val
    }
    else if (op == 0xFE) // Database subsection
    {
      parse_length(f); // db index
    }
    else if (op == 0xFB) // Hash table sizes
    {
      parse_length(f); // total keys
      parse_length(f); // keys with expiry
    }
    else // It's a key-value pair!
    {
      long long expiry = -1;

      if (op == 0xFC) // Timestamp in ms
      {
        uint64_t ms;
        f.read((char *)&ms, 8);
        expiry = ms;
        op = read_byte(f); // Read the value type byte that follows
      }
      else if (op == 0xFD) // Timestamp in seconds
      {
        uint32_t s;
        f.read((char *)&s, 4);
        expiry = (long long)s * 1000;
        op = read_byte(f); // Read the value type byte that follows
      }

      // 'op' is now the value type (0 = string)
      string key = parse_string(f);
      string val = parse_string(f);

      Entry e;
      e.type = ValueType::STRING;
      e.strValue = val;
      e.expiry = expiry;
      gStorage[key] = e;
    }
  }
}

// ================= MAIN SERVER =================

int main(int argc, char *argv[]) // for multiple servers in different prt
{
  // Replication stage will run something like:

  // master: 6379
  // replica1: 6380
  // replica2: 6381

  // So multiple Redis instances run simultaneously.

  int port = 6379; // by default port
  for (int i = 1; i < argc; i++)
  {
    string arg = argv[i];
    if (arg == "--port" && i + 1 < argc)
    {
      port = stoi(argv[i + 1]);
      i++;
    }
    else if (arg == "--replicaof" && i + 1 < argc)
    {
      // localhost 6379
      string repl = argv[i + 1];

      size_t space = repl.find(' ');
      masterHost = repl.substr(0, space);
      masterPort = stoi(repl.substr(space + 1));

      isReplica = true;

      i++;
    }
    else if (arg == "--dir" && i + 1 < argc)
    {
      config_dir = argv[i + 1];
      i++;
    }
    else if (arg == "--dbfilename" && i + 1 < argc)
    {
      config_dbfilename = argv[i + 1];
      i++;
    }
  }

  load_rdb_file();

  int server_fd = socket(AF_INET, SOCK_STREAM, 0);
  if (server_fd < 0)
  {
    cerr << "Failed to create server socket\n";
    return 1;
  }

  int reuse = 1;
  setsockopt(server_fd, SOL_SOCKET, SO_REUSEADDR, &reuse, sizeof(reuse));

  sockaddr_in server_addr{};
  server_addr.sin_family = AF_INET;
  server_addr.sin_addr.s_addr = INADDR_ANY;
  server_addr.sin_port = htons(port);

  if (bind(server_fd, (sockaddr *)&server_addr, sizeof(server_addr)) != 0)
  {
    cerr << "Bind failed\n";
    return 1;
  }

  if (listen(server_fd, 5) != 0)
  {
    cerr << "Listen failed\n";
    return 1;
  }

  vector<pollfd> poll_fds;

  struct pollfd p;
  p.fd = server_fd;
  p.events = POLLIN;
  p.revents = 0;
  poll_fds.push_back(p);

  if (isReplica)
  {
    master_fd = connect_to_master();

    if (master_fd >= 0)
    {
      send_ping_to_master(master_fd);
      read_master_response(master_fd); // read +PONG

      send_replconf_listening_port(master_fd, port);
      read_master_response(master_fd); // read +OK

      send_replconf_capa(master_fd);
      read_master_response(master_fd); // read +OK

      send_psync(master_fd);

      // 1. Read the +FULLRESYNC line byte-by-byte
      string resync_line = "";
      char c;
      while (recv(master_fd, &c, 1, 0) > 0)
      {
        resync_line += c;
        if (resync_line.size() >= 2 && resync_line.substr(resync_line.size() - 2) == "\r\n")
          break;
      }

      // 2. Read the RDB length line (e.g., "$88\r\n") byte-by-byte
      string rdb_len_str = "";
      while (recv(master_fd, &c, 1, 0) > 0)
      {
        rdb_len_str += c;
        if (rdb_len_str.size() >= 2 && rdb_len_str.substr(rdb_len_str.size() - 2) == "\r\n")
          break;
      }

      // 3. Extract the length and read the EXACT RDB bytes
      int rdb_len = stoi(rdb_len_str.substr(1, rdb_len_str.size() - 3));
      int remaining = rdb_len;
      char chunk[4096];

      while (remaining > 0)
      {
        int bytes_to_read = min((int)sizeof(chunk), remaining);
        int r = recv(master_fd, chunk, bytes_to_read, 0);
        if (r <= 0)
          break;
        remaining -= r;
      }

      // 4. Read any trailing commands (like GETACK) sent immediately after the RDB
      int extra;
      do
      {
        extra = recv(master_fd, chunk, sizeof(chunk), MSG_DONTWAIT);
        if (extra > 0)
        {
          masterBuffer.append(chunk, extra);
        }
      } while (extra > 0);

      process_master_commands();
      // add master connection to poll loop
      struct pollfd mp;
      mp.fd = master_fd;
      mp.events = POLLIN;
      mp.revents = 0;

      poll_fds.push_back(mp);
    }
  }

  while (true)
  {
    long long now = current_time_ms();

    // ---------- BLPOP TIMEOUT ----------
    for (auto &pair : blpopWaiters)
    {
      auto &q = pair.second;

      for (int i = 0; i < q.size();)
      {
        BlockedClient bc = q[i];

        if (bc.expireTime != -1 && now >= bc.expireTime)
        {
          string resp = "*-1\r\n";
          send(bc.fd, resp.c_str(), resp.size(), 0);

          unblock_client(bc.fd);

          q.erase(q.begin() + i);
        }
        else
        {
          i++;
        }
      }
    }

    // ---------- XREAD BLOCK TIMEOUT ----------
    for (int i = 0; i < xreadWaiters.size();)
    {
      auto &bc = xreadWaiters[i];

      if (bc.expireTime != -1 && now >= bc.expireTime)
      {
        string resp = "*-1\r\n";

        send(bc.fd, resp.c_str(), resp.size(), 0);

        unblock_client(bc.fd);

        xreadWaiters.erase(xreadWaiters.begin() + i);
      }
      else
      {
        i++;
      }
    }

    // ---------- WAIT BLOCK TIMEOUT ----------
    for (int i = 0; i < waitWaiters.size();)
    {
      auto &w = waitWaiters[i];

      if (w.expireTime != -1 && now >= w.expireTime)
      {
        int c = 0;
        for (int r_fd : replicas)
        {
          if (replica_offsets[r_fd] >= w.targetOffset)
            c++;
        }

        string resp = ":" + to_string(c) + "\r\n";
        send(w.fd, resp.c_str(), resp.size(), 0);

        unblock_client(w.fd);
        waitWaiters.erase(waitWaiters.begin() + i);
      }
      else
      {
        i++;
      }
    }

    // ---------- POLL ----------
    int ret = poll(poll_fds.data(), poll_fds.size(), 50);
    if (ret <= 0)
      continue;

    for (int i = 0; i < poll_fds.size(); i++)
    {
      if (!(poll_fds[i].revents & POLLIN))
        continue;

      if (poll_fds[i].fd == server_fd)
      {
        sockaddr_in client_addr{};
        socklen_t client_len = sizeof(client_addr);

        int client_fd = accept(server_fd,
                               (sockaddr *)&client_addr,
                               &client_len);

        if (client_fd >= 0)
          poll_fds.push_back({client_fd, POLLIN, 0});

        // ---Check Auto-Auth on Connection ---
        if (gAclUsers.find("default") == gAclUsers.end())
        {
          gAclUsers["default"] = AclUser(); // Ensure default exists
        }

        if (gAclUsers["default"].nopass)
        {
          client_states[client_fd] = {true, "default"};
        }
        else
        {
          client_states[client_fd] = {false, ""};
        }
      }
      // handle command for replicas
      else if (poll_fds[i].fd == master_fd)
      {
        char buffer[4096];

        int bytes = recv(master_fd, buffer, sizeof(buffer), 0);
        if (bytes <= 0)
          continue;

        masterBuffer.append(buffer, bytes);

        process_master_commands();
      }
      else
      {
        char buffer[4096] = {0};

        if (blockedFDs.count(poll_fds[i].fd))
          continue;

        int bytes_read = recv(poll_fds[i].fd, buffer, sizeof(buffer) - 1, 0);
        if (bytes_read > 0)
          buffer[bytes_read] = '\0';

        if (bytes_read <= 0)
        {
          blockedFDs.erase(poll_fds[i].fd);
          close(poll_fds[i].fd);
          poll_fds.erase(poll_fds.begin() + i);
          i--;
        }
        else
        {
          string raw(buffer, bytes_read);

          int pos = 0;

          while (pos < bytes_read)
          {
            // Extract the exact byte length of the current command
            int consumed = 0;
            consumed += 1; // '*'
            while (buffer[pos + consumed] != '\r')
              consumed++;
            consumed += 2; // \r\n

            int num = stoi(string(buffer + pos + 1, consumed - 3));

            for (int j = 0; j < num; j++)
            {
              consumed++; // '$'
              int lenStart = pos + consumed;
              while (buffer[pos + consumed] != '\r')
                consumed++;
              int len = stoi(string(buffer + lenStart, consumed - lenStart));
              consumed += 2; // \r\n
              consumed += len;
              consumed += 2; // \r\n
            }

            // Slice exactly this command from the buffer
            string command_raw(buffer + pos, consumed);

            vector<string> parsed = resp_parser(buffer + pos);
            if (parsed.empty())
              break;

            string response = handle_command(parsed, poll_fds[i].fd);
            if (!response.empty())
              send(poll_fds[i].fd, response.c_str(), response.size(), 0);

            // Propagate write commands safely
            string cmd = parsed[0];
            transform(cmd.begin(), cmd.end(), cmd.begin(), ::toupper);

            if (cmd == "SET") // Add other write commands here later if needed
            {
              for (int fd : replicas)
              {
                send(fd, command_raw.c_str(), command_raw.size(), 0);
              }
              // Only the master increments its write offset
              if (!isReplica)
              {
                masterReplOffset += command_raw.size();
              }
            }

            pos += consumed;
          }
        }
      }
    }
  }

  close(server_fd);
  return 0;
}
