# AWS connections

An AWS connection is a reusable, immutable local label associated with one OCI
Vault Secret. Multiple S3 sources can use the same connection; sources in
different AWS accounts use different connections.

## Secret JSON schema v1

Create a Secret in a compartment that the RAIJIN VM can inspect and read. Its
current version must contain this JSON document:

```json
{
  "schema_version": 1,
  "connection_name": "Financeiro Produção",
  "aws_account_id": "123456789012",
  "default_region": "us-east-1",
  "bootstrap_access_key_id": "AKIA...",
  "bootstrap_secret_access_key": "...",
  "migration_role_arn": "arn:aws:iam::123456789012:role/raijin-data-migration-role",
  "batch_operations_role_arn": "arn:aws:iam::123456789012:role/raijin-batch-restore-role",
  "control_bucket": "financeiro-raijin-control",
  "private_endpoint": {
    "sts_endpoint_url": "https://sts.us-east-1.example.internal",
    "s3_endpoint_url": "https://vpce-example.s3.us-east-1.example.internal",
    "s3control_endpoint_url": "https://control.vpce-example.s3.us-east-1.example.internal",
    "s3_addressing_style": "virtual",
    "tls_ca_bundle_path": "/etc/private-cloud/ca.crt"
  }
}
```

`private_endpoint` é opcional. Omita o objeto inteiro para usar os endpoints
públicos regionais escolhidos normalmente pelo SDK. Quando informado, cada
origem HTTPS é independente: informe somente os serviços que possuem endpoint
privado; campos ausentes ou vazios continuam usando o endpoint público do
respectivo serviço. Isto permite, por exemplo, S3 por PrivateLink e STS/S3
Control públicos. `s3_addressing_style` assume `auto` se omitido e
`tls_ca_bundle_path` também é opcional. O caminho da CA identifica um arquivo
absoluto instalado pela infraestrutura na VM/container do Raijin.

Um endpoint de interface S3 normalmente publica as variantes `bucket`,
`accesspoint` e `control` com o mesmo identificador `vpce`. Quando
`s3control_endpoint_url` estiver vazio e `s3_endpoint_url` tiver exatamente o
formato AWS `https://bucket.vpce-...s3.<região>.vpce.amazonaws.com`, o Raijin
grava e usa a variante derivada `https://control.vpce-...`. Uma URL explícita
de S3 Control sempre prevalece e qualquer falha nesse endpoint é um erro, sem
fallback silencioso. Um hostname S3 customizado ou não reconhecido não é
reescrito: nesse caso, S3 Control usa o endpoint regional público.

STS é outro serviço: ele exige um Interface VPC Endpoint próprio
(`com.amazonaws.<região>.sts`) ou, sem essa URL, será acessado no endpoint STS
regional público. Os campos manuais da interface continuam disponíveis como
override operacional durante o cadastro, sem criar um modo especial no Raijin.

`connection_name` is only a suggested label. When the connection is created,
RAIJIN copies the operator-confirmed label into PostgreSQL and never changes it
from a later Secret version. Internal processing uses database IDs, never this
label.

The access key is used only to assume `migration_role_arn`; temporary AWS
credentials are not persisted. The migration and Batch role ARNs must belong
to `aws_account_id`. Every connection requires a unique control bucket within
that AWS account. RAIJIN generates the manifest/report prefix from internal
connection, source and wave IDs.

## Operator flow

1. In **Settings → AWS connections**, click **Refresh OCI Secrets**.
2. RAIJIN reads every Secret it is permitted to inspect and read in the
   configured compartments. It caches only OCID, name and schema compatibility;
   it does not store or display Secret content.
3. Select a compatible Secret, set the immutable display label and register
   the connection.
4. Run its pre-check. It validates the payload, AssumeRole, account identity
   and control bucket without listing source objects or starting a restore.
5. In **Migrations**, select the connection when creating each source.

The **View configuration** action shows only non-sensitive fields from the
current Secret version: account, default region, control bucket and the two
role ARNs. The bootstrap access key and secret access key are never returned
to the browser. Use **Sync Secret** after rotating or correcting a Secret
version: it updates the connection's displayed region and control bucket while
preserving the immutable local label and AWS account identity.

An AWS connection represents one AWS account, one control bucket and one AWS
region. Sources created with that connection inherit its region and the field
is read-only in the console. To migrate a bucket in another region, create a
separate connection with a control bucket in that region. Before discovery and
before every paid Batch restore submission, RAIJIN checks the region returned
by `HeadBucket` for both the source and the control bucket. A restore is
blocked unless the connection, actual source bucket and control bucket regions
are identical.

## Restore evidence and failure handling

Each Batch restore submission creates an immutable local restore attempt with
the AWS Batch Job ID, region, manifest ETag, expected object count and later
the completion-report location and ETag. A wave does **not** move to
`RESTORING` merely because the Batch Job is `Complete`. RAIJIN imports the
completion report per object and classifies its immutable evidence before it
records `RESTORE_REQUEST_ACCEPTED`.

For each report row, RAIJIN preserves the object/version, task result, HTTP
status, AWS error code and error message. The wave report groups those results,
shows counts and sample keys, and gives an operator action. AWS reports
`RestoreAlreadyInProgress` as a failed Batch task, but the requested state
already exists; RAIJIN therefore treats it as accepted-equivalent and continues
availability polling without submitting a duplicate restore. Other error codes
place the wave in `RESTORE_REQUEST_FAILED` and stop transfer. If historical
processing failed before importing an available report, the operator can queue
evidence recovery for the existing Job ID; this does not create a new paid
Batch job. Reprocessing remains reserved for a genuine cause that requires a
new submission and preserves the previous attempt for audit.

Only currently compatible Secrets appear in the registration combobox. A
connection already registered remains in the database if a later Secret version
is invalid; its pre-check and operations then report the incompatibility.

## Retiring a legacy installation

Older RAIJIN releases used global AWS fields and separate credential Secrets.
Before upgrading, register and pre-check an equivalent JSON connection. For
each active source, use the audited connection-adoption operation; it verifies
the AWS region, migration role, Batch Operations role and control bucket before
changing only the source-to-connection reference. Inventory, waves, queue and
events are retained unchanged. Once every active source has a connection,
RAIJIN clears the global AWS configuration and no worker fallback remains.

Terraform then removes only the legacy access-key and secret-key Secrets it
previously managed. Customer-created legacy Secrets should be scheduled for
deletion through the OCI Console after the connection pre-check and a normal
worker cycle have succeeded.

## Terraform options

The Resource Manager stack supports three operating modes:

- Create a Vault and Key, then create platform Secrets.
- Reuse a customer Vault and Key by OCID; Terraform can still create platform
  Secrets and the optional first AWS-connection template Secret.
- Disable platform Secret creation and supply an existing PostgreSQL password
  Secret. The customer is then responsible for those Secrets and policies.

When **Create Secret discovery/read policies** is enabled, Terraform creates
two statements in each configured Secret compartment for the VM Dynamic Group:
inspect Secret metadata and read Secret bundles. Disable it only when the
customer manages equivalent least-privilege policies independently.

## Alteração de perfil regional associado a sources

Na edição da região, o código AWS permanece somente leitura. O botão **Salvar**
apresenta as alterações e as sources afetadas para confirmação quando o perfil
já está associado a sources. A aplicação exige manutenção global `QUIESCENT`,
executores retidos e nenhuma operação local em andamento; o perfil e os
snapshots de rota das sources são atualizados na mesma transação. Configurações
divergentes ou modificadas após a prévia impedem o rollout.

Após a confirmação da prévia, se ainda não houver manutenção ativa, a interface
solicita autorização separada para iniciá-la e mostra os executores enquanto
aguarda o repouso. Ela revalida a prévia antes de aplicar. Cancelar o
acompanhamento não encerra a manutenção nem aplica a alteração; se a conexão
falhar durante a solicitação, confira o estado em Configurações antes de tentar
novamente. A manutenção permanece ativa e sua liberação é sempre manual.
Se a página for recarregada durante a espera, o acompanhamento retoma após a
autenticação. Como o formulário não é armazenado, nenhuma nova aplicação é
iniciada automaticamente após a recarga. Se a solicitação anterior já havia
começado, ela pode ter sido aplicada: confira o perfil e, se necessário, revise
e confirme novamente depois do repouso.

Para trocar o bucket de controle ou desativar a região, tentativas de restore
não concluídas e preparações retomáveis impedem a alteração. Resolva a operação
sem excluir suas evidências antes de tentar novamente. O procedimento não move
nem apaga manifestos ou relatórios do bucket anterior e não valida acesso à AWS
automaticamente. Após salvar, valide a rota, a autenticação e as permissões do
novo bucket antes de liberar a manutenção; conserve o bucket antigo conforme a
política de retenção e as necessidades de auditoria.
