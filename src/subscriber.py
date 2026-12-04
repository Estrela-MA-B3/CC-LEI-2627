import socket
import threading
import time
import util
import eventCast
import subControl
from typing import List,Dict,Tuple,Set
import configParser
import mylock

# ==================================================
# SUBSCRIBER
# ==================================================

class Subscriber:

    def __init__(self, config:configParser.ConfigSubscriber):
        #DADOS
        self.id:int = config["id"]
        self.inicio = 0.0
        #Vamos assumir que é (ip,porta)
        self.broker_control: Tuple[str, int] = config["broker_control"]
        self.log:str = config["log"]
        self.duration: int = config["duration"]
        #Vamos assumir que subscribe é uma lista de (filtro, QoS)
        self.subscribe : List[Tuple[str, int]] = config["subscribe"]
        #Vamos assumir que é uma lista de (tempo,True=subscribe ou false=unsubscribe (1 ou 0), topico, qos (apenas usado no True)) neste momento não dividimos mas depois pode ser dividido
        self.actions: List[Tuple[int, bool, str, int]] = config["at"]
        self.messages:Dict[str,Dict[str,Dict[str,Tuple[mylock.Lock,Set[int]]]]] = {}
        #ESTADO
        self.running:threading.Event = threading.Event()
        self.threads_udp:Dict[str,Tuple[threading.Event,int]] = {} #topico -> (evento que controla término de thread de leitura, qos)
        #SOCKET
        self.control_socket = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        self.control_socket.setsockopt(socket.SOL_SOCKET,socket.SO_REUSEADDR,1)
        #LOCKS
        self.threads_udpLock = mylock.Lock()
        self.control_socketLock = mylock.Lock()
        self.messagesLock = mylock.Lock()
        self.logLock = mylock.Lock()

    # ==================================================
    # CICLO PRINCIPAL
    # ==================================================

    def executar(self):
            thread_list:List[threading.Thread] = []
            self.inicio = time.monotonic()
            try:                
                self.control_socket.connect(self.broker_control)
                #Caso tenha mais subscricoes estas são feitas paralelamente em varias threads
                for subscricao in self.subscribe:
                    thread = threading.Thread(target=self.acaoProgramada,args=(0,True,subscricao[0],subscricao[1]),daemon=True) 
                    thread_list.append(thread)
                    thread.start()
                #Cria uma thread para cada ação
                for acao in self.actions:
                    thread = threading.Thread(target=self.acaoProgramada,args=(acao[0],acao[1],acao[2],acao[3]),daemon=True) 
                    thread_list.append(thread)
                    thread.start()
                #Adormece até ao momento de terminar e depois termina
                time.sleep(self.duration-time.monotonic()+self.inicio)

            except Exception as e:
                print(f"Erro: {e}")
            
            finally:
                try:
                    to_message = subControl.constroiTOMessage(False,self.id)
                    with self.control_socketLock.write:
                        self.control_socket.sendall(to_message)
                except Exception:
                    pass
                self.running.set()
                for thread in thread_list:
                    thread.join()
                util.fechar(self.control_socket)

    # ===================================================
    # FUNCAO DE THREAD - CRIA SOCKET/SUBSCREVE/CICLO_UDP
    # ===================================================

    def acaoProgramada(self,tempo :int,tipo : bool,topico : str,qos : int):
        data_socket = None
        udp_thread = None
        evento = None
        data_port = 0
        try:
            rs = tipo
            cs = not tipo
            if rs: 
                data_socket = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
                data_socket.setsockopt(socket.SOL_SOCKET,socket.SO_REUSEADDR,1)
                data_socket.bind(('', 0))
                data_port = data_socket.getsockname()[1]
                evento = threading.Event()
            #Constroi a mensagem dependendo se é de subscricao ou publicacao
            mensagem = subControl.constroiMessage(False,False,rs,cs,False,qos,self.id,topico,data_port) 
            #Adormece a thread até que esteja no momento de atuar
            if tempo>0: 
                time.sleep(max(tempo-time.monotonic()+self.inicio,0))
            #Inicia a thread de leituras
            if rs and evento is not None:
                udp_thread = threading.Thread(target=self.cicloUDP,args=(data_socket,evento))
                with self.threads_udpLock.write:
                    self.threads_udp[topico] = (evento,qos)
                udp_thread.start()
            #Envia a mensagem 
            with self.control_socketLock.write:
                self.control_socket.sendall(mensagem)
            #Se for uma ação de unsubscribe aciona o evento próprio da thread e remove-a do dicionário
            if cs:
                with self.threads_udpLock.write:
                    tuplo = self.threads_udp.pop(topico,None)
                    if tuplo is not None:
                        tuplo[0].set()
               
        except OSError:
            return
        finally:
            #Para as threads de ação programada de subscribe, esperamos que o cicloUDP termine e fechamos o socket
            if udp_thread is not None: udp_thread.join()
            if data_socket is not None: util.fechar(data_socket)

    # ================================================================================
    # CICLO_UDP - RESPONSAVEL POR RECEBER METRICAS E CRIAR THREADS PARA O TRATAMENTO
    # ================================================================================

    def cicloUDP(self, data_socket:socket.socket, evento:threading.Event):
        data_socket.settimeout(1.0)
        while not self.running.is_set() and not evento.is_set():
            try:
                mensagem, addr = data_socket.recvfrom(2048)
                thread = threading.Thread(target=self.tratamentoEventCast,args=(mensagem, addr,data_socket))
                thread.start()
            except socket.timeout:
                continue
            except OSError as e:
                return

    # ===================================================
    # RECEBE UMA MENSAGEM COM METRICA E FAZ O TRATAMENTO 
    # ===================================================

    def tratamentoEventCast(self,mensagem:bytes,addr:Tuple[str,int],data_socket:socket.socket):
        try:
            ack, qos, message_id, identificador, topico, metrica, valida = eventCast.interpretarEventCast(mensagem)
            if valida:
                ack_message = eventCast.constroiAckMessage(message_id,self.id,topico)
                data_socket.sendto(ack_message,addr)
                self.regista_mensagem(self.id,message_id,topico,metrica,qos)
            else:
                retransmit_message = eventCast.constroiFastRetransmitMessage(message_id,self.id,topico)
                data_socket.sendto(retransmit_message,addr)

        except (OSError, ValueError):        
            return
        
    # ==================================================
    # REGISTA UMA MENSAGEM NA LOG - VERIFICA QOS
    # ==================================================

    def regista_mensagem(self,identificador:int,message_id:int,topico:str,metricaRecebida:str,qos:int):
        qosEfetivo = self.encontraQoS(topico,qos)
        set_registo = None
        try:
            regiao, estacao, metrica = topico.split("/")
            with self.messagesLock.write:
                if (regiao in self.messages and estacao in self.messages[regiao] and metrica in self.messages[regiao][estacao]):
                    set_registo = self.messages[regiao][estacao][metrica]
                if set_registo is None: 
                        if (regiao in self.messages and estacao in self.messages[regiao] and metrica in self.messages[regiao][estacao]):
                            set_registo = self.messages[regiao][estacao][metrica]
                        else: 
                            set_registo = self.messages.setdefault(regiao, {}).setdefault(estacao, {}).setdefault(metrica, (mylock.Lock(),set()))
            if qosEfetivo == 2:
                with set_registo[0].read:
                    if (message_id in set_registo[1]): return
                with set_registo[0].write:
                    if(message_id in set_registo[1]): return
                    set_registo[1].add(message_id)
            with self.logLock.write:
                util.registaLog(self.log, identificador, topico, message_id)          
        except Exception:
            return

    def encontraQoS(self,topico:str,qos:int):
        if qos == 1: return qos
        with self.threads_udpLock.read:
            lista = list(self.threads_udp.items())
        for filtro,filtro_qos in lista:
            if (util.filtroCorresponde(filtro,topico)) and filtro_qos[1] == 2: return 2
        return 1

   

    

    
    