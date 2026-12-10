import socket 
import threading
import time
import subControl
import eventCast
import util
import configParser
from configParser import FluxoPublicacao
import mylock
from typing import List,Dict,Tuple


# ==================================================
# PUBLISHER
# ==================================================

class Publisher:

    def __init__(self, config:configParser.ConfigPublisher):
        #DADOS
        self.id:int = config["id"]
        self.inicio:float = 0.0
        #Vamos assumir que é (ip,porta)
        self.broker_control : Tuple[str,int] = config["broker_control"]
        self.broker_data : Tuple[str,int] = (config["broker_control"][0],-1)
        self.log :str = config["log"]
        self.start_after :int= config["start_after"]
        #Vamos assumir que publish é uma lista de (topico, QoS, count, rate)
        self.publish : List[FluxoPublicacao]= config["publish"]
        self.drain: int= config["drain"]
        #ESTADO
        self.runningTCP:int = len(self.publish)
        #SOCKET
        self.control_socket = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        self.control_socket.setsockopt(socket.SOL_SOCKET,socket.SO_REUSEADDR,1)
        #LOCKS
        self.runningTCPLock = mylock.Lock()
        self.control_socketLock = mylock.Lock()
        self.logLock = mylock.Lock()
        
    # ==================================================
    # CICLO PRINCIPAL
    # ==================================================
 
    def executar(self):
        thread_list: List[threading.Thread] = []
        try:
            self.control_socket.connect(self.broker_control)
            self.inicio = time.monotonic()
            #Enviar a primeira mensagem com registo da publicação e um pedido da porta UDP do broker
            mensagem = subControl.constroiMessage(True,True,True,False,False,self.publish[0][1],self.id,self.publish[0][0],0)
            self.control_socket.sendall(mensagem)
            resposta = subControl.recebeMensagemSubControl(self.control_socket)
            udp, ps, rs, cs, to, QoS, identificador, porta, topico = subControl.interpretar_SubControl(resposta)
            if (subControl.tem_porta(udp,ps,rs)):
                self.broker_data = (self.broker_data[0],porta)
            else: 
                print("Erro não recebeu a porta UDP do broker")
                return
            #Inicia o ciclo de publicação com o registoPub a False
            thread = threading.Thread(target=self.cicloPublicacao,args=(self.publish[0][0],self.publish[0][1],self.publish[0][2],self.publish[0][3],False))
            thread.start()
            thread_list.append(thread)
            #Inicia os restantes ciclos de publicação com o registoPub a True
            for i in range(1,len(self.publish)): 
                thread = threading.Thread(target=self.cicloPublicacao,args=(self.publish[i][0],self.publish[i][1],self.publish[i][2],self.publish[i][3],True))
                thread.start()
                thread_list.append(thread)
            #Espera que todos os ciclos de publicação terminem o que vai fazer com que runningTCP == 0
            while (True):
                with self.runningTCPLock.read:
                    if self.runningTCP <=0: break
                time.sleep(1)
            #Envia uma mensagem de terminação ordenada ao broker que limpa todos os registos que ainda estavam por limpar
            to_message = subControl.constroiTOMessage(True,self.id)
            with self.control_socketLock.write:
                self.control_socket.sendall(to_message)

        except Exception as e:
            import traceback
            traceback.print_exc()
            print(f"Erro: {e}")
        
        finally:
            for thread in thread_list:
                thread.join()
            util.fechar(self.control_socket)

    # ==================================================
    # FUNCAO DE THREAD - FAZ SUBSCRICAO/CICLO_UDP
    # ==================================================

    def cicloPublicacao(self,topico:str,qos:int,count:int,rate:float,registaPub:bool):
        try:
            if registaPub:
                #Manda a mensagem de registo de publicação
                mensagem = subControl.constroiMessage(False,True,True,False,False,qos,self.id,topico,0)
                with self.control_socketLock.write:
                    self.control_socket.sendall(mensagem)
            #Inicia o ciclo de envios
            self.cicloUDP(topico,qos,count,rate)
            #Envia a mensagem de final do envio da publicação
            mensagem = subControl.constroiMessage(False,True,False,True,False,qos,self.id,topico,0)
            with self.control_socketLock.write:
                self.control_socket.sendall(mensagem)
            
        except OSError:
            return
        
        finally:
            with self.runningTCPLock.write:
                self.runningTCP -=1

    # ==========================================================
    # CICLO_UDP - RESPONSAVEL POR ENVIAR METRICAS COM THREADS
    # ==========================================================

    def cicloUDP(self,topico:str,qos:int,count:int,rate:float):
        data_socket = None
        parar = threading.Event()
        message_id = 1
        thread_ack = None
        try:
            #Uma opção é cada thread teria o seu socket e recebia o seu ack do message_id
            data_socket = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
            data_socket.setsockopt(socket.SOL_SOCKET,socket.SO_REUSEADDR,1)
            acks_lock:mylock.Lock = mylock.Lock()
            acks:Dict[int,bool] = {}
            time.sleep(max(self.start_after-time.monotonic()+self.inicio,0))
            thread_ack = threading.Thread(target=self.recebeAcks,args=(acks,data_socket,acks_lock,parar,qos,topico))
            thread_ack.start()
            while (count>0 and not parar.is_set()):
                thread_send = threading.Thread(target=self.enviaMetrica,args=(topico,acks,data_socket,message_id,qos,acks_lock))
                thread_send.start()
                count -= 1
                message_id = (message_id + 1) 
                time.sleep(1/rate)
            espera = time.monotonic()
            while (time.monotonic()-espera < self.drain and not parar.is_set()):
                cond = True
                with acks_lock.read:
                    for valor in acks.values():
                        if (valor==False): 
                            cond = False
                            break
                if (cond): break
                time.sleep(max(0, min(0.5, espera + self.drain - time.monotonic())))
        except OSError:
            return
        finally:
            parar.set()
            if thread_ack is not None: thread_ack.join()
            if data_socket is not None: util.fechar(data_socket)

    # ==================================================================
    # FUNCAO DE THREAD - ENVIA UMA METRICA E RETRANSMITE SE NECESSÁRIO
    # ==================================================================

    def enviaMetrica(self,topico:str,acks:Dict[int,bool],my_socket:socket.socket,message_id:int,qos:int, lock:mylock.Lock):
        addr = self.broker_data
        message = eventCast.constroiMessage(False,qos,message_id,self.id,topico,"",True)
        with lock.write:
            acks[message_id]=False
        my_socket.sendto(message,addr)
        with self.logLock.write:
            util.registaLog(self.log, self.id, topico, message_id)
        inicio = time.monotonic()
        tempo = 0.1
        while time.monotonic()-inicio < self.drain:
            time.sleep(max(0,min(0.5,self.drain-time.monotonic()+inicio)))
            with lock.read:
                if acks[message_id]:
                    break
            try:
                my_socket.sendto(message,addr)
                tempo*=2
            #Erros que permitem retentar e obter sucesso
            except (BlockingIOError, InterruptedError):
                tempo*=4
                continue
            except OSError:
                break

    # ============================================================
    # FUNCAO DE THREAD - RESPONSAVEL POR REGISTAR ACKS RECEBIDOS
    # ============================================================

    def recebeAcks(self,acks:Dict[int,bool],my_socket:socket.socket, lock:mylock.Lock, parar: threading.Event, qos: int, topic: str):
        time.sleep(max(self.start_after-time.monotonic()+self.inicio,0))
        my_socket.settimeout(1.0)
        while not parar.is_set():
            try:
                resposta, addr = my_socket.recvfrom(1024)
                thread = threading.Thread(target=self.tratamentoEventCast,args=(acks,my_socket,lock,addr,qos,topic,resposta))
                thread.start()
            except (socket.timeout, InterruptedError, ConnectionResetError):
                continue
            except OSError:
                parar.set()
                break


    def tratamentoEventCast(self,acks: Dict[int,bool], my_socket: socket.socket, lock: mylock.Lock, addr: Tuple[str,int], qos: int, topic: str, resposta: bytes):
        try:
            ack, qos, message_id, identificador, topico, metrica, valida = eventCast.interpretarEventCast(resposta)
        except Exception:
            return
        if valida:
            if ack:
                if qos==1:
                    with lock.write:
                        if message_id in acks: acks[message_id] = True
                else:
                    message = eventCast.constroiMessage(False,qos,message_id,self.id,topic,"",True)
                    my_socket.sendto(message,addr)


        
    




    


    