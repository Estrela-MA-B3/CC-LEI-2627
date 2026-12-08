import socket
import threading
import time
import subControl
import eventCast
import configParser
import mylock
import util
from typing import List,Dict,Tuple,Set,Optional
from queue import Queue

# ==================================================
# ESTRUTURAS DA ARVORE
# ==================================================

class RegionNode:
    def __init__(self):
        # Subscritores de "regiao/*"
        self.subscribers:Dict[int,int] = {}  # {subscriber_id: qos}
        self.children:Dict[str,StationNode] = {}     # {estacao: StationNode}

class StationNode:
    def __init__(self):
        # Subscritores de "regiao/estacao/*"
        self.subscribers:Dict[int,int] = {}  # {subscriber_id: qos}
        self.children:Dict[str,TopicLeaf] = {}     # {metrica: TopicLeaf}

class TopicLeaf:
    def __init__(self, qos:int):
        # QoS definida no registo do topico
        self.qos = qos
        # Message_id -> (Lock,{subscriber_id: (timestamp)})
        self.messages:Dict[int, Tuple[mylock.Lock,Dict[int,float]]] = {}
        # Subscritores do topico especifico
        self.subscribers:Dict[int,int] = {}  # {subscriber_id: qos}      

# ==================================================
# BROKER
# ==================================================

class Broker:

    def __init__(self, broker_id:int, config:configParser.ConfigBroker):
        #DADOS
        self.id = broker_id
        self.bind = config["bind"]
        self.control_port = config["control_port"]
        self.data_port = config["data_port"]
        self.duration = config["duration"]
        self.evict_after = config["evict_after"]
        self.peer = config["peer"]
        # Dicionário onde vou manter os tópicos: Região -> Estação -> Métrica -> Dict(Subscribers,Qos)/Qos Publisher/Acks: Dicionario : Message_id -> (Lista de Waiting Acks)
        #Usar a presença de Message_id para verificar se a mensagem já foi enviada uma vez, isto é, se o broker já recebeu aquele message_id, ao procurar pelos subscritores a mandar, só recolhe os que tem QoS = 1 
        self.topics:Dict[str,RegionNode] = {}
        # Dicionário de subscriber id -> (Endereço,{topico: portaUDP})
        self.subscritores:Dict[int,Tuple[str,Dict[str,int]]] = {}
        # Dicionário de publisher id -> Endereço
        self.publishers:Dict[int,Set[str]] = {}
        # Tuplo com os sockets de publishers e subscritores 
        self.sockets:Tuple[Dict[int,socket.socket],Dict[int,socket.socket]] = ({},{})
        # Array de mensagens de controlo para reenviar aos peers
        self.peer_queues:Dict[str,Queue[bytearray|None]] = {}
        # Threads das ligações TCP a peers que foram aceites (as do conector ficam em list_thread, em executar)
        self.peer_threads:List[threading.Thread] = []
        
        #ESTADO 
        self.running:threading.Event = threading.Event()

        #SOCKETS
        self.control_socket = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        self.control_socket.setsockopt(socket.SOL_SOCKET,socket.SO_REUSEADDR,1)
        self.data_socket = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        self.data_socket.setsockopt(socket.SOL_SOCKET,socket.SO_REUSEADDR,1)

        #LOCKS
        self.topicLock = mylock.Lock()
        self.subscritoresLock = mylock.Lock()
        self.publishersLock = mylock.Lock()
        self.socketsLock = mylock.Lock()
        self.pqLock = mylock.Lock()
        self.peerThreadsLock = mylock.Lock()

    # ==================================================
    # CICLO PRINCIPAL
    # ==================================================

    def executar(self):
        tcp_thread = None 
        udp_thread = None
        list_thread : List[threading.Thread] = list()
    
        try:

            self.control_socket.bind((self.bind, self.control_port))
            self.control_socket.listen()
            self.data_socket.bind((self.bind, self.data_port))

            tcp_thread = threading.Thread(target=self.cicloTCP,daemon=True)
            udp_thread = threading.Thread(target=self.cicloUDP,args=(self.data_socket,self.running),daemon=True)
            
            for endPorta in self.peer:
                self.peer_queues[endPorta[0]] = Queue()
                # Só o broker com o IP menor abre a ligação TCP; o outro espera por ela no accept (cicloTCP)
                if self.souConector(endPorta):
                    thread = threading.Thread(target=self.conexaoPeerEventCast,args=(endPorta,),daemon=True)
                    list_thread.append(thread)
                    thread.start()

            tcp_thread.start()
            udp_thread.start()
    
            inicio = time.monotonic()
    
            self.running.wait(max(self.duration - (time.monotonic() - inicio),0))
           
        except Exception as e:
            print(f"Erro no broker: {e}")
    
        finally:
            self.running.set()
            with self.pqLock.read:
                for lista in self.peer_queues.values():
                    if lista: lista.put(None)
            # A ligação a cada peer é partilhada (leitura + escrita) e fica registada em self.sockets. Por isso é preciso esperar que as threads dos peers enviem o TO aos peers antes de tentar fechar os sockets.
            for t in list_thread:
                t.join()
            with self.peerThreadsLock.read:
                aceites = list(self.peer_threads)
            for t in aceites:
                t.join()
            util.fechar(self.control_socket)
            util.fechar(self.data_socket)
            self.fecha_sockets()
            if tcp_thread is not None: tcp_thread.join()
            if udp_thread is not None: udp_thread.join()

    # ==================================================
    # FUNÇÃO DE CICLO DOS SOCKETS - SUBCONTROL (TCP)
    # ==================================================
    
    def cicloTCP(self):
        self.control_socket.settimeout(1.0)
        while not self.running.is_set():
            try:
                client_socket, client_address = self.control_socket.accept()

                with self.pqLock.read:
                    is_peer = client_address[0] in self.peer_queues

                if is_peer:
                    # Peer com IP menor: esta ligação serve os dois sentidos (lê e escreve)
                    thread = threading.Thread(target=self.ligacaoPeer,args=(client_socket, client_address),daemon=True)
                    thread.start()
                    with self.peerThreadsLock.write:
                        self.peer_threads.append(thread)
                else:
                    thread = threading.Thread(target=self.tratamentoSubControl,args=(client_socket, client_address))
                    thread.start()

            except socket.timeout:
                continue
            except OSError:
                self.running.set()
    
    # ==================================================
    # TRATAMENTO DE UMA MENSAGEM RECEBIDA - SUBCONTROL
    # ==================================================

    # Queremos que os erros neste caso fiquem contidos dentro da thread. A thread de accept não precisa de terminar só porque um socket fechou 
    def tratamentoSubControl(self, client_socket:socket.socket, client_address:Tuple[str,int]):
        id = 0
        tipo = 0
        try:
            buffer = subControl.recebeMensagemSubControl(client_socket)
            udp, ps, rs, cs, to, QoS, identificador, porta, topico = subControl.interpretar_SubControl(buffer)
            tipo = 0 if ps else 1
            with self.pqLock.read:
                id = - identificador if  client_address[0] in self.peer_queues else identificador
            with self.socketsLock.write:
                self.sockets[tipo][id] = client_socket
            while not self.running.is_set():
                if (rs and topico):
                    if (ps): 
                        self.registoPub(id,topico,QoS,client_address[0])
                    else: 
                        self.subscricaoSub(id,topico,QoS,porta,client_address[0])
                elif (cs): 
                    if (ps): self.cancelaPublicacao(id,topico,client_address[0])
                    else: self.cancelarSubscricao(id,topico,client_address[0])
                elif (to): 
                    self.terminacaoOrdenada(ps,id,client_address[0])
                    break
                # So enviamos uma mensagem se estiver a pedir a porta UDP
                if (udp and ps): self.mensagemSubControl(client_socket,self.id)
                buffer = subControl.recebeMensagemSubControl(client_socket)
                udp, ps, rs, cs, to, QoS, identificador, porta, topico = subControl.interpretar_SubControl(buffer) 
        except Exception:
            pass
        finally:
            if id == 0: 
                util.fechar(client_socket)
            else:
                with self.socketsLock.write:
                    s = self.sockets[tipo].pop(id,None)
                if s is not None: util.fechar(s)

    def mensagemSubControl(self, client_socket:socket.socket,identificador:int):
        try:
            udp_message = subControl.constroiUDPMessage(identificador,self.data_port)
            client_socket.sendall(udp_message)
        except OSError as e:
            raise e

    # =====================================================================
    # SOCKET PRINCIPAL DO EVENTCAST - RECEÇÃO E ENVIO DE PUBLICAÇÕES (UDP)
    # =====================================================================

    def cicloUDP(self,data_socket : socket.socket, evento : threading.Event):
        data_socket.settimeout(1.0)
        while not self.running.is_set() and not evento.is_set():
            try:
                mensagem, addr = data_socket.recvfrom(1024)
    
                thread = threading.Thread(target=self.tratamentoEventCast,args=(mensagem, addr,data_socket))
                thread.start()
            
            except socket.timeout:
                continue
            except OSError:
                evento.set()

    def tratamentoEventCast(self, mensagem:bytes, addr:Tuple[str,int],data_socket:socket.socket):
            try: 
                ack, qos, message_id, identificador, topico, metrica, valida = eventCast.interpretarEventCast(mensagem)
            except Exception:
                return
            if not ack:
                if valida:
                    thread_ack = threading.Thread(target=self.enviaACKEventCast,args=(message_id,addr,data_socket,""))
                    thread_ack.start()
                    self.cicloEnvioPublicao(mensagem,topico,message_id)
                    thread_ack.join()
                else:
                    self.enviaFREventCast(message_id,addr,data_socket,"")

    # =========================================
    # TRATAMENTO DE ACKS DO EVENTCAST 
    # =========================================

    def cicloRecebeACKS(self,data_socket : socket.socket, evento : threading.Event, topico: str):
        data_socket.settimeout(1.0)
        while not self.running.is_set() and not evento.is_set():
            try:
                mensagem, addr = data_socket.recvfrom(1024)
    
                thread = threading.Thread(target=self.tratamentoACKEventCast,args=(mensagem, addr,data_socket,topico))
                thread.start()
            
            except socket.timeout:
                continue
            except OSError:
                evento.set()

    def tratamentoACKEventCast(self, mensagem:bytes, addr:Tuple[str,int],data_socket:socket.socket,topic:str):
            try: 
                ack, qos, message_id, identificador, topico, metrica, valida = eventCast.interpretarEventCast(mensagem)
            except Exception:
                return
            if ack:
                if valida:
                    with self.pqLock.read:
                        if addr[0] in self.peer_queues: identificador = - identificador
                    #qos é usado como flag de auxílio que indica se é um ack normal ou se é um fastRetransmit 
                    if qos==1:
                        self.registaAckEventCast(message_id,topic,identificador,addr[0])
                    # Assumir que temos acesso à metrica porque está guardada na estrutura de dados
                    elif qos==2: 
                        self.fastRetransmit(message_id,topic,identificador,addr,data_socket)  

    def enviaACKEventCast(self,message_id:int, addr:Tuple[str,int],data_socket:socket.socket,topico:str):
        ack_message = eventCast.constroiAckMessage(message_id,self.id,topico)
        self.enviaPublicacao(addr,ack_message,data_socket)

    def enviaFREventCast(self,message_id:int, addr:Tuple[str,int],data_socket:socket.socket,topico:str):
        fr_message = eventCast.constroiFastRetransmitMessage(message_id,self.id,topico)
        self.enviaPublicacao(addr,fr_message,data_socket)

    def cicloEnvioPublicao(self, mensagem:bytes, topico: str, message_id:int):
        #Operação com Lock para ver quem são os destinatários a enviar!
        sub_dic, ack_dic = self.obterDestinatarios(topico,message_id)
        if sub_dic is None or ack_dic is None: return

        data_socket = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        data_socket.setsockopt(socket.SOL_SOCKET,socket.SO_REUSEADDR,1)
        data_socket.bind((self.bind,0))
        evento = threading.Event()
        ack_thread = threading.Thread(target=self.cicloRecebeACKS,args=(data_socket,evento,topico))
        ack_thread.start()

        for id_sub,endereco in sub_dic.items():
            with ack_dic[0].write:
                ack_dic[1][id_sub] = time.monotonic()
            self.enviaPublicacao(endereco,mensagem,data_socket)
        tempo = 0.1
        while not self.running.wait(tempo) and not evento.is_set():
            with ack_dic[0].read:
                lista = list(ack_dic[1].items())
            if not lista: break
            for id_sub, tempo in lista:
                evicted = False
                # Verifica se está no momento de fazer evict 
                if time.monotonic() - tempo > self.evict_after:
                    thread = threading.Thread(target=self.terminacaoOrdenada,args=(False, id_sub, sub_dic[id_sub][0]))
                    thread.start()
                    evicted=True
                #Verifica se ele foi terminado por completo
                else: 
                    with self.subscritoresLock.read:
                        if (id_sub not in self.subscritores):
                            evicted = True
                # Caso um dos testes anteriores seja positivo não é feita nova retransmissão                   
                if evicted:
                    with ack_dic[0].write:
                        ack_dic[1].pop(id_sub,None)
                else: self.enviaPublicacao(sub_dic[id_sub],mensagem,data_socket)
            tempo *= 2
        evento.set()
        ack_thread.join()
        data_socket.close()

    def registaAckEventCast(self,message_id:int,topico:str,identificador:int,endIP:str):
        ack_dic = None
        partes = topico.split("/")
        if len(partes) != 3 or any(not parte or parte == "*" for parte in partes):return
        with self.topicLock.read:
            if partes[0] in self.topics:
                if partes[1] in self.topics[partes[0]].children:
                    if partes[2] in self.topics[partes[0]].children[partes[1]].children:
                        if message_id in self.topics[partes[0]].children[partes[1]].children[partes[2]].messages:
                            ack_dic = self.topics[partes[0]].children[partes[1]].children[partes[2]].messages[message_id]
        if ack_dic is not None: 
            with ack_dic[0].write:
                ack_dic[1].pop(identificador, None)
               
    def fastRetransmit(self, message_id: int, topico: str, identificador: int, addr:Tuple[str,int],data_socket:socket.socket):
        partes = topico.split("/")
        if len(partes) != 3 or any(not parte or parte == "*" for parte in partes):
                                return None
        regiao, estacao, metrica = partes
        with self.topicLock.read:
            # Procurar regiao
            region_node = self.topics.get(regiao)
            if region_node is None:
                return 
            # Procurar estacao
            station_node = region_node.children.get(estacao)
            if station_node is None:
                return                 
            # Procurar topico
            metric_node = station_node.children.get(metrica)
            if metric_node is None:
                return
            ack_dic = metric_node.messages.get(message_id)
            if ack_dic is None:
                return
            #A publicação já não está registada
            qos = metric_node.qos
            if qos == 0:
                return
        message = eventCast.constroiMessage(False,qos,message_id,self.id,topico,"",True)
        with ack_dic[0].read:
            if identificador in ack_dic[1]:
                self.enviaPublicacao(addr,message,data_socket)

    # ==================================================
    # CONEXÕES COM PEERS 
    # ==================================================

    def souConector(self, peer: Tuple[str, int]) -> bool:
        return socket.inet_aton(self.bind) < socket.inet_aton(peer[0])

    def conexaoPeerEventCast(self, peer: Tuple[str, int]):
        # Só corre no broker conector (IP menor). Depois de ligar, a ligação serve os dois sentidos.
        control_socket = None
        for _ in range(20):
            # Como só um dos lados tenta ligar, damos mais tentativas ao peer para arrancar
            if self.running.wait(0.5): break
            s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
            try:
                s.connect(peer)
                control_socket = s
                break
            except Exception:
                s.close()
        if control_socket is None:
            with self.pqLock.write:
                self.peer_queues.pop(peer[0],None)
            return
        self.ligacaoPeer(control_socket, peer)

    def ligacaoPeer(self, control_socket: socket.socket, endereco: Tuple[str, int]):
        # Gere a ligação TCP única com um peer: esta thread escreve (fila -> socket)
        # e uma thread auxiliar lê (socket -> tratamentoSubControl).
        ip = endereco[0]
        with self.pqLock.read:
            fila = self.peer_queues.get(ip,None)
        if fila is None:
            util.fechar(control_socket)
            return
        peer_fechou = threading.Event()
        leitor = threading.Thread(target=self.leituraPeer,args=(control_socket,endereco,fila,peer_fechou),daemon=True)
        leitor.start()
        try:
            while not self.running.is_set():
                mensagem = fila.get()
                if mensagem is None:
                    break
                message = subControl.alteraPorta(mensagem, self.data_port)
                control_socket.sendall(message)
            if not peer_fechou.is_set():
                message = subControl.constroiTOMessage(True,self.id)
                control_socket.sendall(message)
        except Exception:
            pass
        finally:
            with self.pqLock.write:
                self.peer_queues.pop(ip,None)
            #Evita que a leitura fique presa a ler mensagem do socket
            util.fechar(control_socket)
            leitor.join()

    def leituraPeer(self, control_socket: socket.socket, endereco: Tuple[str, int], fila: "Queue[Optional[bytearray]]", recebiTO: threading.Event):
        try:
            self.tratamentoSubControl(control_socket, endereco)
        finally:
            # Se a leitura terminar por causa do peer
            if not self.running.is_set():
                #Informo a thread de envio que recebi uma TO ou que a conexão falhou
                recebiTO.set()
                #Acordo a thread
                fila.put(None)

    # ==================================================
    # REGISTO DE PUBLICACAO / TOPICO
    # ==================================================

    def registoPub(self,publisher_id:int, topico:str, qos:int, endIP: str):
        partes = topico.split("/")
        if len(partes) != 3 or any(not parte or parte == "*" for parte in partes):
            return 
        
        regiao, estacao, metrica = partes
        
        # Insere na arvore todas as estruturas que é preciso criar 
        with self.topicLock.write:
                node = self.topics.setdefault(regiao, RegionNode()).children.setdefault(estacao, StationNode()).children.setdefault(metrica, TopicLeaf(0))
                if node.qos != 0: return
                node.qos = qos
                pub_message = subControl.constroiMessageBA(False,True,True,False,False,qos,self.id,topico,self.data_port)
                self.floodPeers(pub_message,endIP)
            
        with self.publishersLock.write:
            self.publishers.setdefault(publisher_id, set()).add(topico)

    # ==================================================
    # SUBSCRICAO
    # ==================================================

    def subscricaoSub(self, subscriber_id:int, topico:str, qos:int, portaUDP:int, endIP:str):
        partes = topico.split("/")
        
        # Subscrição com formato inválido 
        if len(partes) < 2 or len(partes)>3:
            return 

        # Faz a subscrição
        if len(partes) == 2 and partes[1] == "*":
            #regiao/*
            with self.topicLock.write:
                self.topics.setdefault(partes[0], RegionNode()).subscribers[subscriber_id] = qos
                if (len(self.topics[partes[0]].subscribers) == 1):
                    sub_message = subControl.constroiMessageBA(False,False,True,False,False,1,self.id,topico,self.data_port)
                    self.floodPeers(sub_message,endIP)

        elif len(partes) == 3:
            if partes[2] == "*":
                #regiao/estacao/*
                with self.topicLock.write:
                    self.topics.setdefault(partes[0], RegionNode()).children.setdefault(partes[1],StationNode()).subscribers[subscriber_id] = qos
                    if (len(self.topics[partes[0]].children[partes[1]].subscribers) == 1):
                        sub_message = subControl.constroiMessageBA(False,False,True,False,False,1,self.id,topico,self.data_port)
                        self.floodPeers(sub_message,endIP)


            else:
                #regiao/estacao/metrica
                with self.topicLock.write:
                    self.topics.setdefault(partes[0], RegionNode()).children.setdefault(partes[1],StationNode()).children.setdefault(partes[2],TopicLeaf(0)).subscribers[subscriber_id] = qos
                    if (len(self.topics[partes[0]].children[partes[1]].children[partes[2]].subscribers) == 1):
                        sub_message = subControl.constroiMessageBA(False,False,True,False,False,1,self.id,topico,self.data_port)
                        self.floodPeers(sub_message,endIP)
        
        #Não respeita uma das três estruturas disponíveis
        else: return

        with self.subscritoresLock.write:
            #Atualiza as subscricoes do subscriber 
            tuplo = self.subscritores.setdefault(subscriber_id, (endIP,{}))
            tuplo[1][topico] = portaUDP


    # ==================================================
    # CANCELAMENTO DE SUBSCRICAO
    # ==================================================

    def cancelaPublicacao(self, subscriber_id: int, topico: str, endIP: str):
        #Vai buscar todos os topicos registados
        with self.publishersLock.write:
            topicos = self.publishers.get(subscriber_id,None)
            if topicos is None or topico not in topicos: return
            topicos.remove(topico)
        #Atualiza a árvore de topicos para indicar que não tem mais um qos registado para aquele topico e informa os peers
        with self.topicLock.write:
            regiao,estacao,metrica = topico.split("/")
            self.topics[regiao].children[estacao].children[metrica].qos = 0
            self.topics[regiao].children[estacao].children[metrica].messages = {}
            if (endIP!=""):
                cancelaPub_message = subControl.constroiMessageBA(False,True,False,True,False,1,self.id,topico,self.data_port)
                self.floodPeers(cancelaPub_message,endIP)

    # ==================================================
    # CANCELAMENTO DE SUBSCRICAO
    # ==================================================

    def cancelarSubscricao(self, subscriber_id:int, topico:str, endIP:str):
        partes = topico.split("/")

        # Subscrição com formato inválido 
        if len(partes) < 2 or len(partes) > 3 or "*" in partes[:-1]:
            return

        with self.topicLock.read:
            region_node = self.topics.get(partes[0],None)
            if region_node is None:
                return 
    
            # Cancelar regiao/*
            if len(partes) == 2:
                if partes[1] == "*":
                    if (region_node.subscribers.pop(subscriber_id,None) is None): return
                    if (len(region_node.subscribers) == 0):
                        mensagem = subControl.constroiMessageBA(False,False,False,True,False,1,self.id,topico,self.data_port)
                        self.floodPeers(mensagem,endIP)
                        if (len(region_node.children)==0): 
                            self.topics.pop(partes[0],None)
                #Algo do tipo regiao/smth não é valido
                else:
                    return 

            else:
                station_node = region_node.children.get(partes[1],None)
                if station_node is None:
                    return 
                # Cancelar regiao/estacao/* 
                if partes[2] == "*":
                    if (station_node.subscribers.pop(subscriber_id,None) is None): return
                    if (len(station_node.subscribers)==0):
                            mensagem = subControl.constroiMessageBA(False,False,False,True,False,1,self.id,topico,self.data_port)
                            self.floodPeers(mensagem,endIP)
                            if (len(station_node.children) == 0):
                                region_node.children.pop(partes[1],None)
                                if (len(region_node.subscribers) == 0 and len(region_node.children)==0):
                                    self.topics.pop(partes[0],None)
                            
                
                else:
                    metric_node = station_node.children.get(partes[2],None)
                    if metric_node is None:
                        return
                    # Cancelar regiao/estacao/metrica
                    if (metric_node.subscribers.pop(subscriber_id,None) is None): return
                    #Testa se não tem mais subscritores
                    if (len(metric_node.subscribers)==0):
                        mensagem = subControl.constroiMessageBA(False,False,False,True,False,1,self.id,topico,self.data_port)
                        self.floodPeers(mensagem,endIP)
                        #Testa se não é um tópico registado para além de não ter subscritores 
                        if (metric_node.qos == 0):
                            station_node.children.pop(partes[2],None)
                            if (len(station_node.subscribers)==0 and len(station_node.children) == 0):
                                region_node.children.pop(partes[1],None)
                                if (len(region_node.subscribers) == 0 and len(region_node.children)==0):
                                    self.topics.pop(partes[0],None)

        #Remove a subscricao do dicionario de portas do subscritor
        with self.subscritoresLock.write:
            self.subscritores[subscriber_id][1].pop(topico,None)

    # ==================================================
    # TERMINACAO ORDENADA
    # ==================================================

    def terminacaoOrdenada(self, ps:bool, identificador:int, endIP: str):
        # Caso seja um PUBLISHER
        if ps or identificador<0:
            #Vai buscar todos os topicos registados
            with self.publishersLock.read:
                topicos = list(self.publishers.get(identificador,[]))
            #Cancela todos os registos de publicação
            for topico in topicos:
                self.cancelaPublicacao(identificador,topico,endIP)
            #Remove o publisher
            with self.publishersLock.write:
                self.publishers.pop(identificador,None)
            #Remove e fecha o socket para os publishers
            with self.socketsLock.write:
                socket = self.sockets[0].pop(identificador,None)
                if socket is not None: util.fechar(socket)
    
        # Caso seja um SUBSCRIBER
        if not ps or identificador<0:
            with self.subscritoresLock.write:
                tuplo = self.subscritores.get(identificador,None)
                topicos = list(tuplo[1].keys()) if tuplo is not None else []
            #Cancela todas as subscrições
            for topico in topicos:
                self.cancelarSubscricao(identificador,topico,endIP)
            #Remove subscritor 
            with self.subscritoresLock.write:
                self.subscritores.pop(identificador,None)
            #Remove o socket e fecha para os subscribers
            with self.socketsLock.write:
                socket = self.sockets[1].pop(identificador,None)
                if socket is not None: util.fechar(socket)

    # ==================================================
    # PESQUISA DE DESTINATARIOS
    # ==================================================

    def obterDestinatarios(self, topico:str, message_id:int)->Tuple[Optional[Dict[int,Tuple[str,int]]], Optional[Tuple[mylock.Lock ,Dict[int, float]]]]:
        partes = topico.split("/")
        
        if len(partes) != 3 or any(not parte or parte == "*" for parte in partes):
            return None, None

        regiao, estacao, metrica = partes

        with self.topicLock.read:
            # Procurar regiao
            region_node = self.topics.get(regiao)
    
            if region_node is None:
                return None, None
    
            # Procurar estacao
            station_node = region_node.children.get(estacao)
    
            if station_node is None:
                return None, None
    
            # Procurar topico
            metric_node = station_node.children.get(metrica)
    
            if metric_node is None:
                return None, None
    
            publication_qos = metric_node.qos
    
            nodes : List[List[Tuple[int,int]]] = [
                list(region_node.subscribers.items()),
                list(station_node.subscribers.items()),
                list(metric_node.subscribers.items())
            ] 

        lista : List[Tuple[Tuple[int,Tuple[str,int]],int]] = list()

        with self.subscritoresLock.read:
            filtro = f"{regiao}/*"
            for subscriber_id, subscription_qos in nodes[0]:
                porta = self.subscritores.get(subscriber_id,("",{}))[1].get(filtro,0)
                if porta != 0:
                    lista.append(((subscriber_id,(self.subscritores[subscriber_id][0],porta)),subscription_qos))
    
            filtro = f"{regiao}/{estacao}/*"
            for subscriber_id, subscription_qos in nodes[1]:
                porta = self.subscritores.get(subscriber_id,("",{}))[1].get(filtro,0)
                if porta != 0:
                    lista.append(((subscriber_id,(self.subscritores[subscriber_id][0],porta)),subscription_qos))
    
            filtro = f"{regiao}/{estacao}/{metrica}"
            for subscriber_id, subscription_qos in nodes[2]:
                porta = self.subscritores.get(subscriber_id,("",{}))[1].get(filtro,0)
                if porta != 0:
                    lista.append(((subscriber_id,(self.subscritores[subscriber_id][0],porta)),subscription_qos))


        with self.topicLock.write:
            #Reset das mensagens quando chegamos ao limite e voltamos ao início
            if message_id == 0: metric_node.messages.clear()
            metrica_registada = True if message_id in metric_node.messages else False
            # Caso o ack_dic não esteja vazio significa que estemos a lidar com um caso onde o ack do broker se perder, logo não temos que transmitir
            if metrica_registada and metric_node.messages[message_id][1]: return None,None
            ack_dic = metric_node.messages.get(message_id,(mylock.Lock(),{}))
            if metrica_registada is False:
                metric_node.messages[message_id]=ack_dic

        # Acumular subscritores encontrados, eliminar duplicados e definir QoS em uso
        matching_subscribers:Dict[int,Tuple[Tuple[str,int],int]] = {}

        for sub,subscription_qos in lista:
            qos_atual = matching_subscribers.get(sub[0],((0,0),0))[1]
            if qos_atual == 0:
                matching_subscribers[sub[0]] = (sub[1],min(subscription_qos,publication_qos))
            elif publication_qos == 2 and qos_atual == 1 and subscription_qos == 2:
                matching_subscribers[sub[0]] = (sub[1],subscription_qos)

        resultado : Dict[int,Tuple[str,int]] = {k: v[0] for k, v in matching_subscribers.items() if v[1] == 1} if metrica_registada else {k: v[0] for k, v in matching_subscribers.items()}
        

        return resultado, ack_dic

    # ==================================================
    # FUNCAO DE FECHO DE SOCKETS 
    # ==================================================

    def fecha_sockets (self):
        with self.socketsLock.write:
            for s in self.sockets[0].values():
                util.fechar(s)
            for s in self.sockets[1].values():
                util.fechar(s)

    # ==================================================
    # ENVIA PUBLICAÇÃO - EVENTCAST
    # ==================================================

    def enviaPublicacao(self,endereco:Tuple[str,int],mensagem:bytes,data_socket:socket.socket):
        try:
            data_socket.sendto(mensagem,endereco)
        except OSError:
            return

    # ==================================================
    # COLOCA AS MENSAGENS NAS QUEUES DOS PEERS
    # ==================================================

    def floodPeers(self, mensagem: bytearray, endIP: str):
        with self.pqLock.read:
            for ip,lista in self.peer_queues.items():
                if lista and ip != endIP: lista.put(mensagem)