# Guia per a agents — oorq

`oorq` integra RQ amb OpenObject. La branca `api_v5` és la d'OpenERP v5.
Consulta el [README](README.md) per a les altres branques, la configuració
dels workers i el procediment de desplegament i reversió.

## On treballar

- [Decoradors i execució de jobs](oorq/decorators.py), [tasques](oorq/tasks.py)
  i [integració amb ERP](oorq/oorq.py).
- [Workers](oorq/worker.py) i [gestió automàtica de workers](oorq/autoworker.py).
- [Tests d'integració amb ERP](oorq/tests/test_oorq/tests/) i
  [tests a l'arrel](tests/).

## Validació

Mantén la compatibilitat amb Python 2.7 i 3.11 i amb les versions de
dependències del checkout. No prenguis els exemples antics del README com
a referència de sintaxi compatible amb Python 3.

Per a les proves d'integració, segueix la guia del checkout
[GISCE ERP](https://github.com/gisce/erp/blob/developer/AGENTS.md). Prepara
PostgreSQL i Redis o Valkey de prova, configura els paths d'ERP i vincula els
addons amb `tools/link_addons.py` des de l'arrel d'ERP. Comprova que els
addons `oorq` i `test_oorq` resolen a la còpia que estàs modificant.
Amb l'entorn de test actiu, executa `destral -m test_oorq`.

Els [workflows](.github/workflows/) són la referència per a les dependències
i variables d'entorn. La matriu d'integració cobreix Python 2.7 i 3.11 amb
Redis 3, 5 i 7 i Valkey 8.

## Què cal preservar

- **Cues i transaccions:** quan toquis `on_commit`, comprova amb cues reals
  el moment d'execució i la semàntica síncrona i asíncrona.
- **Workers amb fork i persistents:** no comparteixis connexions SQL
  heretades amb el fill. En mode persistent, valida jobs consecutius:
  conserva el pool i les memòries cau després d'un èxit i restaura l'estat
  de fil, pila i logging sense contaminar el següent job.
- **Errors i timeouts:** un timeout no és un error ordinari d'un ID; no
  continuïs amb els IDs següents. Si el worker persistent s'ha de reciclar,
  valida que finalitza amb codi no zero abans de reservar un altre job.
