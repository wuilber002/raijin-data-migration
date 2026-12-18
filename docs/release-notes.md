# Notas de atualização

O catálogo `app/static/release-notes.json` associa o hash completo do commit
publicado a um título e uma descrição curta para o operador. Ao publicar uma
alteração relevante, acrescente sua entrada usando o hash realmente incluído na
main. Commits sem entrada tornam a lista explicitamente parcial.

O host registra os commits entre a revisão anterior e a instalada após uma
atualização bem-sucedida. O console mostra apenas entradas que correspondem a
esse intervalo. Atualizações antigas, ou executadas por um controlador de host
que ainda não registra esse intervalo no resultado final, podem não ter notas
disponíveis; não é seguro presumir que o catálogo inteiro foi aplicado.
