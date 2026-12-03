# Hotfix: prioridade de arquivos restaurados e passagem entre sources

## Escopo da versão estável

Esta entrega parte de `1ba3e62`, cujo código de execução é idêntico ao de
`8a015bf`, e mantém o schema **19**. A refatoração dos modelos de leitura
persistidos foi retirada de `main` por reversão, sem reescrever o histórico.
Seu desenvolvimento fica separado em `feature/console-persisted-read-models`;
o checkpoint integral anterior à separação é
`checkpoint/persisted-read-models-20261203` (`eef15ac`).

Não instalar esta versão sobre banco que já tenha schema superior a 19. Isso
exige um procedimento de compatibilidade próprio; não apagar revisões do banco
nem tentar rebaixá-lo. O bundle de produção analisado executava `8a015bf/19`.

## Diagnóstico e política

O bundle `raijin-diagnostic-20261203T125919Z-49efb4478198.zip` mostra os 2.402
objetos da wave #64 disponíveis, enquanto a source `varstation-netskope-bucket`
continua recebendo os despachos. O despachante da source repunha cada slot
concluído e nunca encerrava a rodada para permitir outra decisão global.

A correção tem duas partes independentes:

1. Na seleção global e no claim local, trabalho restaurado disponível precede
   backlog de tiers normais, mesmo quando a pontuação persistida é antiga.
   Cópias temporárias são ordenadas pela expiração mais próxima. Restores sem
   expiração, como os de Intelligent-Tiering, são identificados pelo pedido de
   restore persistido no objeto. O estado `RESTORED` sozinho não distingue as
   classes, pois também é usado para objetos STANDARD disponíveis.
2. Havendo outra source elegível, depois de servir a rodada admitida o
   despachante deixa de repor seus slots. As cópias em andamento terminam;
   reservas ainda não iniciadas voltam à fila. A rodada termina e uma nova
   decisão global escolhe o próximo trabalho. Isso mantém uma única lane e o
   teto de concorrência compartilhado, sem misturar credenciais de sources.

A rodada inicial continua podendo preencher os slots autorizados mesmo se o
primeiro objeto sozinho atingir o limite de bytes do lote. Ao ceder a vez,
alguns slots podem ficar ociosos enquanto o último objeto admitido termina;
essa é a fronteira segura entre despachantes de sources diferentes. Não se
interrompe um objeto nem uma parte multipart apenas para trocar a prioridade.

Retry futuro, wave/projeto pausado, source arquivada e drenagem da source ou do
projeto não contam como trabalho concorrente elegível. Manutenção e drenagem
global continuam sendo barreiras de execução. A atualização não cancela nem
reenvia jobs de restore e não autoriza novo restore pago.

## Instalação e validação na VM

Usar o fluxo existente de manutenção e atualização supervisionada descrito no
[runbook](maintenance-and-safe-update-runbook.md). Registrar o SHA completo
aprovado de `origin/main`, conferir schema 19 e worktree limpo, entrar em
manutenção, aguardar repouso comprovado e criar backup antes de instalar.
Backlog preservado não precisa ser esvaziado. Não limpar leases ou alterar
estados diretamente para contornar a barreira.

Depois do health check e da conferência da revisão, encerrar manutenção
manualmente. Drenagem ou pausas que já existiam continuam ativas e precisam de
liberação separada, deliberada, para permitir transferências.

Nos logs/eventos:

- `CONTINUOUS_TRANSFER_SOURCE_YIELD`: a source termina sua rodada sem reposição;
- `GLOBAL_TRANSFER_LANE_DECISION`: deve escolher trabalho restaurado elegível,
  com justificativa `Restored work precedes ordinary-tier backlog`;
- `CONTINUOUS_TRANSFER_DISPATCH_DECISION`: deve admitir objetos dessa source;
- conferir progresso efetivo e evidência de entrega, não apenas o status da wave.

Para a #64, preservar e comparar o job AWS
`d96b9e75-dfe2-4fba-9d98-1a55525ee805`. Se a cópia restaurada já tiver expirado,
aplica-se o fluxo existente de reaprovação; a instalação não deve recriá-la.

Os testes locais exercitam prioridade, fronteiras de elegibilidade e o loop
real de despacho/settlement com futures determinísticos e chamadas cloud
substituídas. A validação de transferência real na VM permanece operacional,
não é substituída por essas simulações.
