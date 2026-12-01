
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
        self.peer_queues:List[Queue[bytearray|None]|None] = []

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
            
            for i in range(0,len(self.peer)):
                thread = threading.Thread(target=self.conexaoPeerEventCast,args=(self.peer[i],i),daemon=True)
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
                for lista in self.peer_queues:
                    if lista is not None: lista.put(None)
            util.fechar(self.control_socket)
            util.fechar(self.data_socket)
            self.fecha_sockets()
            if tcp_thread is not None: tcp_thread.join()
            if udp_thread is not None: udp_thread.join()
            for t in list_thread: 
                t.join()

    # ==================================================
    # FUNÇÃO DE CICLO DOS SOCKETS - SUBCONTROL (TCP)
    # ==================================================
    
    def cicloTCP(self):
        self.control_socket.settimeout(1.0)
        while not self.running.is_set():
            try:
                client_socket, client_address = self.control_socket.accept()
    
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
        id = -1
        tipo = 0
        try:
            buffer = subControl.recebeMensagemSubControl(client_socket)
            tamanhoTotal, udp, ps, rs, cs, to, QoS, identificador, porta, topico = subControl.interpretar_SubControl(buffer)
            tipo = 0 if ps else 1
            id = identificador
            with self.socketsLock.write:
                self.sockets[tipo][id] = client_socket
            while not self.running.is_set():
                if (rs and topico):
                    if (ps): self.registoPub(identificador,topico,QoS)
                    else: 
                        self.subscricaoSub(identificador,topico,QoS,porta,client_address[0])
                        with self.pqLock.read:
                            for lista in self.peer_queues:
                                if lista is not None: lista.put(buffer)

                elif (cs): 
                    self.cancelarSubscricao(identificador,topico)
                elif (to): 
                    self.terminacaoOrdenada(ps,identificador)
                    break
                # So enviamos uma mensagem se estiver a pedir a porta UDP ou se for uma subscricao para comunicar o qos
                if (udp): self.mensagemSubControl(client_socket,self.id)
                # Se foi gerada uma terminacao ordenada por parte do broker ao publisher ou ao subscriber ele deve terminar
                with self.subscritoresLock.read:
                    if (not ps and (not identificador in self.subscritores)):break
                with self.publishersLock.read: 
                    if (ps and (not identificador in self.publishers) or to):break
                buffer = subControl.recebeMensagemSubControl(client_socket)
                tamanhoTotal, udp, ps, rs, cs, to, QoS, identificador, porta, topico = subControl.interpretar_SubControl(buffer) 
        except Exception:
            pass
        finally:
            if id == -1: 
                util.fechar(client_socket)
            else:
                with self.socketsLock.write:
                    s = self.sockets[tipo].pop(id,None)
                if s is not None: util.fechar(s)

    def mensagemSubControl(self, client_socket:socket.socket,identificador:int):
        try:
            ack_message = subControl.constroiAckMessage(identificador,self.data_port)
            client_socket.sendall(ack_message)
        except OSError as e:
            raise e

    # ==================================================
    # FUNÇÃO DE CICLO DOS SOCKETS - EVENTCAST (UDP)
    # ==================================================

    def cicloUDP(self,data_socket : socket.socket, evento : threading.Event):
        data_socket.settimeout(1.0)
        while not evento.is_set():
            try:
                mensagem, addr = data_socket.recvfrom(1024)
    
                thread = threading.Thread(target=self.tratamentoEventCast,args=(mensagem, addr))
                thread.start()
            
            except socket.timeout:
                continue
            except OSError:
                evento.set()

    # ==================================================
    # TRATAMENTO DE UMA MENSAGEM RECEBIDA - EVENTCAST
    # ==================================================

    #Exceção gerada no tratamento deve ficar contida no tratamento. O Socket não deve ser interrompido porque o tratamento de uma mensagem falhou.
    def tratamentoEventCast(self, mensagem:bytes, addr:Tuple[str,int]):
        try: 
            ack, qos, message_id, identificador, topico, metrica, valida = eventCast.interpretarEventCast(mensagem)
        except Exception:
            return
        
        # Estamos a receber um ACK de um subscritor tem de ter o message_id, identificador e topico, neste caso, metrica = null
        if valida:
            if ack:
                #qos é usado como flag de auxílio que indica se é um ack normal ou se é um fastRetransmit 
                if qos:
                    self.registaAckEventCast(message_id,topico,identificador)
                # Assumir que temos acesso à metrica porque está guardada na estrutura de dados
                else: 
                    self.fastRetransmit(message_id,topico,identificador,addr)

            # Estamos a receber uma nova métrica de um publisher. Neste caso o identificador é o do publisher que acaba por ser também inutil
            else:
                thread_ack = threading.Thread(target=self.enviaACKEventCast,args=(message_id,addr))
                thread_ack.start()
                self.cicloEnvioPublicao(mensagem,topico,message_id)
                thread_ack.join()
        else: 
            if not ack:
                thread_fr = threading.Thread(target=self.enviaFREventCast,args=(message_id,addr))
                thread_fr.start()
                thread_fr.join()

    def registaAckEventCast(self,message_id:int,topico:str,identificador:int):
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
        
    def cicloEnvioPublicao(self, mensagem:bytes, topico: str, message_id:int):
        #Operação com Lock para ver quem são os destinatários a enviar!
        sub_dic, ack_dic = self.obterDestinatarios(topico,message_id)
        if sub_dic is None or ack_dic is None: return
        for id_sub,endereco in sub_dic.items():
            with ack_dic[0].write:
                ack_dic[1][id_sub] = time.monotonic()
            self.enviaPublicacao(endereco,mensagem)
        while not self.running.wait(1):
            with ack_dic[0].read:
                lista = list(ack_dic[1].items())
            if not lista: break
            for id_sub, tempo in lista:
                evicted = False
                # Verifica se está no momento de fazer evict 
                if time.monotonic() - tempo > self.evict_after:
                    thread = threading.Thread(target=self.terminacaoOrdenada,args=(False, id_sub))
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
                else: self.enviaPublicacao(sub_dic[id_sub],mensagem) 
        
    def enviaPublicacao(self,endereco:Tuple[str,int],mensagem:bytes):
        try:
            self.data_socket.sendto(mensagem,endereco)
        except OSError:
            return

    def enviaACKEventCast(self,message_id:int, addr:Tuple[str,int]):
        ack_message = eventCast.constroiAckMessage(message_id,self.id,"")
        try:
            self.data_socket.sendto(ack_message,addr)
        except OSError as e:
            return

    def enviaFREventCast(self,message_id:int, addr:Tuple[str,int]):
        ack_message = eventCast.controiFastRetransmitMessage(message_id,self.id,"")
        try:
            self.data_socket.sendto(ack_message,addr)
        except OSError as e:
            return

    def fastRetransmit(self, message_id: int, topico: str, identificador: int, addr:Tuple[str,int]):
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
            qos = metric_node.qos
        message = eventCast.constroiMessage(False,qos,message_id,self.id,topico,"")
        with ack_dic[0].read:
            if identificador in ack_dic[1]:
                self.enviaPublicacao(addr,message)

    # ==================================================
    # CONEXÕES COM PEERS 
    # ==================================================

    def conexaoPeerEventCast(self,peer:Tuple[str, int],index: int):
        with self.pqLock.read:
            fila = self.peer_queues[index]
        if fila is None: return
        control_socket = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        control_socket.setsockopt(socket.SOL_SOCKET,socket.SO_REUSEADDR,1)
        control_socket.connect(peer)
        data_socket = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        data_socket.setsockopt(socket.SOL_SOCKET,socket.SO_REUSEADDR,1)
        data_socket.bind((self.bind, 0))
        data_port = data_socket.getsockname()[1]
        evento = threading.Event()
        udp_thread = threading.Thread(target=self.cicloUDP,args=(data_socket,evento),daemon=True)
        udp_thread.start()
        try:
            while not self.running.is_set() and not evento.is_set():
                mensagem = fila.get()
                if mensagem is None: break
                message = subControl.alteraPorta(mensagem, data_port)
                control_socket.sendall(message)
        except Exception:
            pass
        finally:
            evento.set()
            with self.pqLock.write:
                self.peer_queues[index] = None
            control_socket.close()
            udp_thread.join()
            data_socket.close()
                
    # ==================================================
    # REGISTO DE PUBLICACAO / TOPICO
    # ==================================================

    def registoPub(self,publisher_id:int, topico:str, qos:int):
        partes = topico.split("/")
        if len(partes) != 3 or any(not parte or parte == "*" for parte in partes):
            return 
        
        regiao, estacao, metrica = partes

        # Insere na arvore todas as estruturas que é preciso criar 
        with self.topicLock.write:
                node = self.topics.setdefault(regiao, RegionNode()).children.setdefault(estacao, StationNode()).children.setdefault(metrica, TopicLeaf(qos))
                node.qos = qos
            
        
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

        elif len(partes) == 3:
            if partes[2] == "*":
                #regiao/estacao/*
                with self.topicLock.write:
                    self.topics.setdefault(partes[0], RegionNode()).children.setdefault(partes[1],StationNode()).subscribers[subscriber_id] = qos
            else:
                #regiao/estacao/metrica
                with self.topicLock.write:
                    self.topics.setdefault(partes[0], RegionNode()).children.setdefault(partes[1],StationNode()).children.setdefault(partes[2],TopicLeaf(0)).subscribers[subscriber_id] = qos
        #Não respeita uma das três estrtuturas disponíveis
        else: return

        with self.subscritoresLock.write:
            #Atualiza as subscricoes do subscriber 
            tuplo = self.subscritores.setdefault(subscriber_id, (endIP,{}))
            tuplo[1][topico] = portaUDP

    # ==================================================
    # CANCELAMENTO DE SUBSCRICAO
    # ==================================================

    def cancelarSubscricao(self, subscriber_id:int, topico:str):
        partes = topico.split("/")

        # Subscrição com formato inválido 
        if len(partes) < 2 or len(partes) > 3 or "*" in partes[:-1]:
            return
        with self.topicLock.read:
            region_node = self.topics.get(partes[0])

            if region_node is None:
                return 
    
            # Cancelar regiao/*
            if len(partes) == 2:
                if partes[1] == "*":
                    node = region_node
                else: return 
    
            else:
                station_node = region_node.children.get(partes[1])
    
                if station_node is None:
                    return 
    
                # Cancelar regiao/estacao/* 
                if partes[2] == "*":
                    node = station_node
    
                else:
                    # Cancelar topico especifico 
                    node = station_node.children.get(partes[2])
    
                    if node is None:
                        return 
    
            if subscriber_id not in node.subscribers:
                return 

        #Retira Subscrição da Árvore de Subscrições
        with self.topicLock.write:
            node.subscribers.pop(subscriber_id,None)

        #Remove a subscricao do dicionario de portas do subscritor
        with self.subscritoresLock.write:
            self.subscritores[subscriber_id][1].pop(topico,None)
        #Remove a subscrição de todos os peers do broker
        mensagem = subControl.controiMessage(False,False,False,True,False,1,subscriber_id,topico,0)
        with self.pqLock.read:
            for lista in self.peer_queues:
                if lista is not None: lista.put(bytearray(mensagem)) 

    # ==================================================
    # TERMINACAO ORDENADA
    # ==================================================

    def terminacaoOrdenada(self, ps:bool, identificador:int):
    
        # Caso seja um PUBLISHER
        if ps:
            with self.publishersLock.write:
                topicos = self.publishers.pop(identificador,[])

            with self.socketsLock.write:
                socket = self.sockets[0].pop(identificador,None)
                if socket is not None: util.fechar(socket)
    
        # Caso seja um SUBSCRIBER
        else:
            with self.subscritoresLock.write:
                tuplo = self.subscritores.get(identificador,None)
                topicos = list(tuplo[1].keys()) if tuplo is not None else []
    
            for topico in topicos:
                self.cancelarSubscricao(identificador,topico)

            with self.subscritoresLock.write:
                self.subscritores.pop(identificador,None)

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

  