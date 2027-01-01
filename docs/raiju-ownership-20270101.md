# Raiju — continuidade e propriedade

Branch: fix/raiju-kei-deadlock-prevention. Incidente: 04:12–04:27 BRT.

- [x] Kei: adquirir controle antes da caixa de alterações, ceder se ocupado.
- [x] Renovação PostgreSQL independente, agrupada e limitada por validade.
- [x] Conferir propriedade nas chamadas de dados e token na liquidação.
- [x] Recuperar ciclos de despacho sem repetir efeitos externos e tarefas P0 órfãs.
- [ ] Reconciliar atividade física e alertar sobre divergências.

Homologação após instalação: acompanhar a #154 durante consolidação,
comparar tokens válidos com execuções observadas e confirmar no bundle
que não houve novo deadlock nem emissão após perda de reserva.
