# Distributed Single Runner Election

Este projeto implementa, do zero e sem uso de bibliotecas externas de coordenação, um sistema de eleição de líder em ambiente distribuído utilizando o algoritmo **Bully**.

O objetivo é garantir que, em um conjunto de instâncias independentes, **apenas um nó por vez** seja responsável por executar tarefas críticas e periódicas, como jobs agendados, consolidação de dados ou rotinas de manutenção.

Cada nó monitora a saúde do líder atual por meio de heartbeats. Em caso de falha detectada, um novo líder é eleito automaticamente com base na prioridade dos nós, garantindo continuidade da execução sem dependência de um coordenador central.

O projeto simula cenários reais de falha, reeleição e recuperação, servindo como estudo prático de algoritmos de eleição em sistemas distribuídos.
