# Nó P2P Simétrico - Transferência de Ficheiros Descentralizada

Este é um sistema de transferência de ficheiros Peer-to-Peer (P2P) simétrico e estático (sem servidor central/tracker), desenvolvido em C++ com recurso a Sockets POSIX e a concorrência assíncrona (`std::thread`, `std::mutex`). 
Cada nó no sistema atua em simultâneo como **Seeder** (Servidor) e **Leecher** (Cliente).

## Requisitos
- Compilador de C++ com suporte para C++11 ou superior (ex: `g++`)
- Sistema Operativo baseado em UNIX (Linux, macOS, WSL) para suporte aos Sockets POSIX.

---

## Como Compilar

Abra o seu terminal e compile o ficheiro fonte com a biblioteca de threads:

```bash
g++ -std=c++11 -pthread Peer.cpp -o peer
```

---

## Como Testar (Cenário de 3 Peers Locais)

O cenário abaixo exemplifica a partilha de um ficheiro de 10 MB entre 3 nós criados na mesma máquina (usando diferentes portas locais).

### Passo 1: Criar o Ficheiro Original (Massa de Dados)
Gere um ficheiro aleatório de 10 MB chamado `arquivo_original.dat`. Este será o ficheiro que o Nó 1 (Seeder inicial) vai partilhar com a rede:
```bash
dd if=/dev/urandom of=arquivo_original.dat bs=1M count=10
```

### Passo 2: Executar o Peer 1 (Seeder Inicial)
Num terminal, inicie o primeiro nó. Ele vai operar na porta **8001**, partilhar o ficheiro e avisar que os seus vizinhos operam nas portas 8002 e 8003. Usaremos a flag `-b` para definir blocos de 4096 bytes (este valor é partilhado com os Leechers via metadados).
```bash
./peer -p 8001 -f arquivo_original.dat -b 4096 --seeder -n 127.0.0.1:8002 -n 127.0.0.1:8003
```

### Passo 3: Executar o Peer 2 (Leecher)
Abra um **segundo terminal**. Este nó vai operar na porta **8002**. O seu objetivo é montar o `ficheiro_final_2.dat`, recolhendo os metadados e os blocos a partir dos seus vizinhos (8001 e 8003).
```bash
./peer -p 8002 -f ficheiro_final_2.dat -n 127.0.0.1:8001 -n 127.0.0.1:8003
```

### Passo 4: Executar o Peer 3 (Leecher)
Abra um **terceiro terminal**. Este nó vai operar na porta **8003** e irá também construir a sua própria cópia local do ficheiro, o `ficheiro_final_3.dat`.
```bash
./peer -p 8003 -f ficheiro_final_3.dat -n 127.0.0.1:8001 -n 127.0.0.1:8002
```

---

## Sincronização e Tolerância a Falhas
- **Multithreading:** A thread Servidora (`accept`) e a thread Cliente (`connect` contínuo aos vizinhos) correm em background e sem se bloquearem. Além disso, cada download/upload paralelo a um vizinho corre também na sua própria "worker thread" destacada (`.detach()`).
- **Mutexes:** Estão implementados `std::mutex` no acesso concorrente ao mapa de blocos lógicos e nas leituras/escritas de disco (`std::fstream`), para prevenir a corrupção do ficheiro enquanto várias peças entram ou saem.
- **Tolerância (Timeouts):** Estão ativados *Timeouts* de rede (`SO_RCVTIMEO` e `SO_SNDTIMEO`). Quando um *peer* vizinho bloqueia ou cai repentinamente a meio do envio de um bloco, o nó remetente falha com um *timeout*, reverte a reserva do bloco no *Mapa de Blocos*, e retoma a sua tentativa numa próxima iteração com o próximo vizinho que o possua.

---

## Verificação de Integridade (Hash)

Para garantir que os ficheiros descarregados pelos nós (Leechers) são exatas cópias do ficheiro original partilhado pelo Seeder, pode usar o utilitário `sha256sum` para comparar os seus hashes criptográficos.

Execute os seguintes comandos no terminal onde os ficheiros foram gerados:

```bash
# Hash do ficheiro original (Nó 1)
sha256sum arquivo_original.dat

# Hash do ficheiro baixado pelo Nó 2
sha256sum ficheiro_final_2.dat

# Hash do ficheiro baixado pelo Nó 3
sha256sum ficheiro_final_3.dat
```

Se o sistema funcionou corretamente e transferiu todos os blocos na íntegra, os três comandos deverão imprimir **exatamente a mesma string alfanumérica** (o hash SHA-256 do ficheiro).
