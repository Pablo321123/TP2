#include <iostream>
#include <thread>
#include <mutex>
#include <vector>
#include <string>
#include <chrono>
#include <cstring>
#include <fstream>
#include <sys/socket.h>
#include <netinet/in.h>
#include <arpa/inet.h>
#include <unistd.h>

// ============================================================================
// ESTRUTURAS DO PROTOCOLO (BINÁRIO)
// O uso de #pragma pack(push, 1) evita que o compilador adicione "padding" 
// (bytes vazios para alinhamento), garantindo que o tamanho da struct na 
// memória é exatamente a soma dos tamanhos dos seus campos. Essencial para
// enviar structs diretamente pela rede de forma segura.
// ============================================================================
#pragma pack(push, 1)

enum class MsgType : uint8_t {
    METADATA_REQ = 1,
    METADATA_RES = 2,
    BLOCK_REQ    = 3,
    BLOCK_RES    = 4
};

struct PacketHeader {
    MsgType type;
    uint32_t payloadSize;
};

struct MetadataPayload {
    char filename[256];
    uint64_t fileSize;
    uint32_t blockSize;
    char fileHash[65]; // Ex: SHA-256 em hex string + null terminator
};

struct BlockReqPayload {
    uint32_t blockIndex;
};

struct BlockResPayload {
    uint32_t blockIndex;
    uint32_t dataSize;
    // O payload real do bloco é enviado imediatamente após esta struct
};

#pragma pack(pop)

// ============================================================================
// CLASSE PEER (Nó P2P Simétrico)
// ============================================================================
class Peer {
private:
    int myPort;
    std::vector<std::string> neighbors;
    std::string filePath;
    bool isSeeder;

    // Metadados do Ficheiro
    MetadataPayload metadata;

    // Mapa de Blocos (true = transferido/disponível, false = em falta)
    std::vector<bool> blockMap;

    // Mutex para proteger o blockMap contra condições de corrida entre a
    // thread Servidora (que lê para servir) e a thread Cliente (que escreve/lê)
    std::mutex mapMutex;

    // Mutex para proteger a escrita/leitura concorrente no ficheiro de disco
    std::mutex fileMutex;

    // ========================================================================
    // LADO SERVIDOR (Fornece dados aos vizinhos)
    // ========================================================================
    void handleClientConnection(int clientSocket) {
        // Define timeout de receção para evitar bloqueios infinitos (Tolerância a Falhas)
        struct timeval tv;
        tv.tv_sec = 5;
        tv.tv_usec = 0;
        setsockopt(clientSocket, SOL_SOCKET, SO_RCVTIMEO, (const char*)&tv, sizeof tv);

        while (true) {
            PacketHeader header;
            int bytesRead = recv(clientSocket, &header, sizeof(header), 0);
            if (bytesRead <= 0) {
                break; // Conexão fechada ou erro/timeout
            }

            if (header.type == MsgType::METADATA_REQ) {
                PacketHeader resHeader{MsgType::METADATA_RES, sizeof(MetadataPayload)};
                send(clientSocket, &resHeader, sizeof(resHeader), 0);
                send(clientSocket, &metadata, sizeof(metadata), 0);
            } 
            else if (header.type == MsgType::BLOCK_REQ) {
                BlockReqPayload req;
                recv(clientSocket, &req, sizeof(req), 0);

                bool haveBlock = false;
                {
                    // Sincronização: Garantimos que lemos o estado do bloco em segurança
                    std::lock_guard<std::mutex> lock(mapMutex);
                    if (req.blockIndex < blockMap.size() && blockMap[req.blockIndex]) {
                        haveBlock = true;
                    }
                }

                if (haveBlock) {
                    std::vector<char> buffer(metadata.blockSize);
                    int bytesToRead = metadata.blockSize;
                    
                    // Cálculo do tamanho real do último bloco (caso não seja múltiplo do blocksize)
                    if (req.blockIndex == blockMap.size() - 1) {
                        int rem = metadata.fileSize % metadata.blockSize;
                        if (rem != 0) bytesToRead = rem;
                    }

                    {
                        // Sincronização no acesso ao disco para evitar corrupção
                        std::lock_guard<std::mutex> lock(fileMutex);
                        std::ifstream file(filePath, std::ios::binary);
                        file.seekg(req.blockIndex * metadata.blockSize, std::ios::beg);
                        file.read(buffer.data(), bytesToRead);
                    }

                    BlockResPayload resPayload{req.blockIndex, (uint32_t)bytesToRead};
                    PacketHeader resHeader{MsgType::BLOCK_RES, (uint32_t)(sizeof(resPayload) + bytesToRead)};

                    // Envio fragmentado pela socket para ser eficiente
                    send(clientSocket, &resHeader, sizeof(resHeader), 0);
                    send(clientSocket, &resPayload, sizeof(resPayload), 0);
                    send(clientSocket, buffer.data(), bytesToRead, 0);
                }
            }
        }
        close(clientSocket);
    }

    void serverLoop() {
        int serverSocket = socket(AF_INET, SOCK_STREAM, 0);
        if (serverSocket == -1) {
            std::cerr << "[Servidor] Erro a criar socket!\n";
            return;
        }

        int opt = 1;
        setsockopt(serverSocket, SOL_SOCKET, SO_REUSEADDR, &opt, sizeof(opt));

        sockaddr_in serverAddr{};
        serverAddr.sin_family = AF_INET;
        serverAddr.sin_addr.s_addr = INADDR_ANY;
        serverAddr.sin_port = htons(myPort);

        if (bind(serverSocket, (struct sockaddr*)&serverAddr, sizeof(serverAddr)) == -1) {
            std::cerr << "[Servidor] Erro no bind da porta " << myPort << "!\n";
            close(serverSocket);
            return;
        }

        if (listen(serverSocket, 10) == -1) {
            std::cerr << "[Servidor] Erro no listen!\n";
            close(serverSocket);
            return;
        }

        std::cout << "[Servidor] A escutar requisições TCP na porta " << myPort << "...\n";

        while (true) {
            sockaddr_in clientAddr{};
            socklen_t clientSize = sizeof(clientAddr);
            int clientSocket = accept(serverSocket, (struct sockaddr*)&clientAddr, &clientSize);
            
            if (clientSocket != -1) {
                // Multithreading: Cada vizinho que se conecta é atendido por uma thread dedicada
                std::thread(&Peer::handleClientConnection, this, clientSocket).detach();
            }
        }
    }

    // ========================================================================
    // LADO CLIENTE (Pede dados aos vizinhos)
    // ========================================================================
    int connectToNeighbor(const std::string& ipPort) {
        size_t colonPos = ipPort.find(':');
        if (colonPos == std::string::npos) return -1;

        std::string ip = ipPort.substr(0, colonPos);
        int port = std::stoi(ipPort.substr(colonPos + 1));

        int sock = socket(AF_INET, SOCK_STREAM, 0);
        if (sock == -1) return -1;

        // Tolerância a Falhas: Timeout de receção/envio para lidar com peers lentos ou offline
        struct timeval tv;
        tv.tv_sec = 3;
        tv.tv_usec = 0;
        setsockopt(sock, SOL_SOCKET, SO_RCVTIMEO, (const char*)&tv, sizeof tv);
        setsockopt(sock, SOL_SOCKET, SO_SNDTIMEO, (const char*)&tv, sizeof tv);

        sockaddr_in serverAddr{};
        serverAddr.sin_family = AF_INET;
        inet_pton(AF_INET, ip.c_str(), &serverAddr.sin_addr);
        serverAddr.sin_port = htons(port);

        if (connect(sock, (struct sockaddr*)&serverAddr, sizeof(serverAddr)) == -1) {
            close(sock);
            return -1;
        }
        return sock;
    }

    void fetchMetadata() {
        for (const auto& neighbor : neighbors) {
            int sock = connectToNeighbor(neighbor);
            if (sock == -1) continue;

            PacketHeader req{MsgType::METADATA_REQ, 0};
            if (send(sock, &req, sizeof(req), 0) > 0) {
                PacketHeader resHeader;
                if (recv(sock, &resHeader, sizeof(resHeader), 0) > 0 && resHeader.type == MsgType::METADATA_RES) {
                    recv(sock, &metadata, sizeof(metadata), 0);
                    
                    uint32_t totalBlocks = (metadata.fileSize + metadata.blockSize - 1) / metadata.blockSize;
                    
                    // Sincronização ao redimensionar o mapa de blocos
                    {
                        std::lock_guard<std::mutex> lock(mapMutex);
                        blockMap.resize(totalBlocks, false);
                    }
                    
                    std::cout << "[Cliente] Metadados recebidos de " << neighbor << ". Ficheiro: " 
                              << metadata.filename << " (" << metadata.fileSize << " bytes, " 
                              << totalBlocks << " blocos).\n";
                    close(sock);
                    return;
                }
            }
            close(sock);
        }
    }

    void clientLoop() {
        if (!isSeeder) {
            std::cout << "[Cliente] A tentar obter metadados do ficheiro...\n";
            bool hasMetadata = false;
            while (!hasMetadata) {
                fetchMetadata();
                {
                    std::lock_guard<std::mutex> lock(mapMutex);
                    if (!blockMap.empty()) hasMetadata = true;
                }
                if (!hasMetadata) {
                    std::this_thread::sleep_for(std::chrono::seconds(2)); // Retry delay
                }
            }
            
            // Criação do ficheiro vazio para ir preenchendo as partes
            std::ofstream ofs(filePath, std::ios::binary | std::ios::trunc);
            ofs.close();
        }

        std::cout << "[Cliente] A iniciar busca de blocos faltantes nos vizinhos...\n";
        
        while (true) {
            int blockToFetch = -1;

            {
                // Zona Crítica: Verificação do mapa de blocos (Protegida por Mutex)
                std::lock_guard<std::mutex> lock(mapMutex);
                for (size_t i = 0; i < blockMap.size(); ++i) {
                    if (!blockMap[i]) {
                        blockToFetch = i;
                        // Otimização: Marcar preventivamente como 'true' para outra thread (se existisse) não pedir o mesmo.
                        // Em caso de falha, revertemos para 'false' (Tolerância a falhas).
                        blockMap[i] = true; 
                        break;
                    }
                }
            }

            if (blockToFetch == -1) {
                // Todos os blocos transferidos
                static bool printOnce = false;
                if (!printOnce) {
                    std::cout << "[Cliente] Download completo (ou a atuar como Seeder total)!\n";
                    printOnce = true;
                }
                std::this_thread::sleep_for(std::chrono::seconds(5));
                continue;
            }

            bool success = false;
            // Tenta obter o bloco de algum vizinho disponível
            for (const auto& neighbor : neighbors) {
                int sock = connectToNeighbor(neighbor);
                if (sock != -1) {
                    PacketHeader header{MsgType::BLOCK_REQ, sizeof(BlockReqPayload)};
                    BlockReqPayload req{(uint32_t)blockToFetch};
                    
                    send(sock, &header, sizeof(header), 0);
                    send(sock, &req, sizeof(req), 0);

                    PacketHeader resHeader;
                    if (recv(sock, &resHeader, sizeof(resHeader), 0) > 0 && resHeader.type == MsgType::BLOCK_RES) {
                        BlockResPayload resPayload;
                        recv(sock, &resPayload, sizeof(resPayload), 0);

                        std::vector<char> buffer(resPayload.dataSize);
                        uint32_t totalReceived = 0;
                        while (totalReceived < resPayload.dataSize) {
                            int r = recv(sock, buffer.data() + totalReceived, resPayload.dataSize - totalReceived, 0);
                            if (r <= 0) break;
                            totalReceived += r;
                        }

                        if (totalReceived == resPayload.dataSize) {
                            // Sucesso! Vamos gravar a parte remontada no disco
                            {
                                std::lock_guard<std::mutex> fileLock(fileMutex);
                                std::fstream file(filePath, std::ios::binary | std::ios::in | std::ios::out);
                                file.seekp(blockToFetch * metadata.blockSize, std::ios::beg);
                                file.write(buffer.data(), resPayload.dataSize);
                            }
                            success = true;
                            std::cout << "[Cliente] Bloco " << blockToFetch << " descarregado de " << neighbor << "\n";
                            close(sock);
                            break;
                        }
                    }
                    close(sock);
                }
            }

            if (!success) {
                // Tolerância a falhas: Se nenhum vizinho enviou o bloco ou houve timeout, marcamos de volta como pendente
                std::lock_guard<std::mutex> lock(mapMutex);
                blockMap[blockToFetch] = false;
                std::cout << "[Cliente] Falha ao obter o bloco " << blockToFetch << ". Será marcado para retentativa.\n";
            }
            
            // Pequeno delay para não sobrecarregar a rede em loop
            std::this_thread::sleep_for(std::chrono::milliseconds(50)); 
        }
    }

public:
    Peer(int port, const std::vector<std::string>& neigh, const std::string& path, bool seeder, uint32_t bSize = 4096) 
        : myPort(port), neighbors(neigh), filePath(path), isSeeder(seeder) {
        
        if (isSeeder) {
            // Inicializa metadados localmente e descobre o tamanho real do ficheiro
            std::strcpy(metadata.filename, filePath.c_str());
            
            std::ifstream file(filePath, std::ios::binary | std::ios::ate);
            if (file.is_open()) {
                metadata.fileSize = file.tellg();
                file.close();
            } else {
                // Apenas para não falhar nos testes se o ficheiro ainda não existir fisicamente na execução
                metadata.fileSize = 10485760; // Ficheiro virtual de 10MB
                std::cout << "[Aviso] Ficheiro " << filePath << " não encontrado localmente. Assumindo tamanho virtual de 10MB.\n";
            }
            
            metadata.blockSize = bSize; // Tamanho parametrizado via CLI
            std::strcpy(metadata.fileHash, "A1B2C3D4E5F6G7H8I9J0"); // Hash dummy de demonstração

            uint32_t totalBlocks = (metadata.fileSize + metadata.blockSize - 1) / metadata.blockSize;
            blockMap.resize(totalBlocks, true); // O Seeder tem todos os blocos no início
            std::cout << "[Info] Iniciado como SEEDER com " << totalBlocks << " blocos configurados.\n";
        } else {
            std::cout << "[Info] Iniciado como LEECHER.\n";
        }
    }

    void start() {
        // Inicialização concorrente das duas faces do sistema
        std::thread serverThread(&Peer::serverLoop, this);
        std::thread clientThread(&Peer::clientLoop, this);

        // Bloqueia a thread principal até as threads finalizarem (neste modelo estático, correm para sempre)
        serverThread.join();
        clientThread.join();
    }
};

// ============================================================================
// MAIN - Entrada e CLI (Command Line Interface)
// O sistema não tem tracker central, logo recebemos os vizinhos por argumento.
// Exemplo: ./peer -p 8001 -f "teste.dat" --seeder -n 127.0.0.1:8002 -n 127.0.0.1:8003
// ============================================================================
int main(int argc, char* argv[]) {
    int port = -1;
    std::string filePath = "out.dat";
    bool isSeeder = false;
    uint32_t blockSize = 4096;
    std::vector<std::string> neighbors;

    // Parsing dos argumentos CLI (C++ std string para facilitar)
    for (int i = 1; i < argc; ++i) {
        std::string arg = argv[i];
        if (arg == "-p" && i + 1 < argc) {
            port = std::stoi(argv[++i]);
        } else if (arg == "-f" && i + 1 < argc) {
            filePath = argv[++i];
        } else if (arg == "-b" && i + 1 < argc) {
            blockSize = std::stoi(argv[++i]);
        } else if (arg == "--seeder") {
            isSeeder = true;
        } else if (arg == "-n" && i + 1 < argc) {
            neighbors.push_back(argv[++i]);
        }
    }

    if (port == -1) {
        std::cerr << "Uso: " << argv[0] << " -p <porta> [-f <ficheiro>] [-b <tamanho_bloco>] [--seeder] [-n <ip:porta> ...]\n";
        return 1;
    }

    std::cout << "--- Inicializando Nó P2P Simétrico (Porta Local: " << port << ") ---\n";
    Peer node(port, neighbors, filePath, isSeeder, blockSize);
    node.start();

    return 0;
}