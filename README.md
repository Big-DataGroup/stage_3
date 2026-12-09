# Distributed Inverted Index Search Engine — Stage 3

Motor de búsqueda distribuido y tolerante a fallos sobre libros de **Project Gutenberg**, desarrollado en **Java 21** con **Maven**. El sistema separa el plano de control (Coordinador) del plano de ejecución (Workers con roles dinámicos `ingest`, `index` y `search`) y permite alternar entre dos arquitecturas distribuidas (**Diseño A** y **Diseño B**) desde un único empaquetado ejecutable (`search-cluster.jar`) manteniendo exactamente el mismo contrato de consulta HTTP.

---

## Arquitectura y Módulos del Proyecto

El repositorio está estructurado como un proyecto Maven multimódulo:

| Módulo | Responsabilidad |
| :--- | :--- |
| `cluster-common` | Configuración de nodos (`NodeConfig`), modelos de tareas (`Assignment`, `TaskType`), segmentos (`IndexSegment`), manifiestos (`IndexManifest`), cliente HTTP del coordinador (`CoordinatorClient`), persistencia atómica (`Storage`) y registro de eventos NDJSON. |
| `common` | Estructuras base del dominio compartido (`DocumentMetadata`, `Posting`), gestor del clúster embebido de Hazelcast con detección automática de interfaz de red (`HazelcastClusterManager`) y registro dinámico en Consul (`ConsulServiceRegistry`). |
| `control-module` | Servidor del **Coordinador** (`CoordinatorServer`): gestiona colas de tareas de ingesta e indexación, almacena documentos crudos, recibe segmentos indexados, publica snapshots versionados y coordina el descubrimiento de miembros Hazelcast. |
| `ingestion-service` | Descarga libros desde Project Gutenberg (`GutenbergClient`), valida los marcadores de inicio/fin de libro, elimina el ruido posterior al pie de Gutenberg conservando la cabecera de metadatos y sube el documento al coordinador (`IngestionTaskHandler`). |
| `indexing-service` | Extrae metadatos (`MetadataParser`: título, autor, idioma, año), tokeniza el texto (`Tokenizer`), ejecuta la lógica común de consulta y filtrado (`QueryEngine`) e implementa los publicadores de segmentos para ambos diseños. |
| `search-service` | Implementa los backends de búsqueda y sincronización de estado (`LocalIndexReplica` para el Diseño A y `DistributedIndexBackend` para el Diseño B). |
| `worker-node` | Punto de entrada unificado (`WorkerNode`), servidor HTTP Javalin, gestión dinámica de roles en caliente (`RoleManager`), integración con Consul y tests de integración completos. |

### Comparativa entre Diseño A y Diseño B

| Característica | Diseño A (`--design=A`) | Diseño B (`--design=B`) |
| :--- | :--- | :--- |
| **Almacenamiento del índice** | Réplica local completa en memoria sincronizada mediante snapshots comprimidos (`.json.gz`) publicados por el Coordinador. | Índice invertido y metadatos particionados en memoria distribuida mediante mapas `IMap` de **Hazelcast** con copias de respaldo entre nodos. |
| **Descubrimiento de red** | Los workers consultan periódicamente al Coordinador (`--coordinator`) para descargar nuevas versiones. | Cada worker detecta automáticamente su IP de salida hacia `--coordinator` (ignorando interfaces virtuales) y descubre a los demás miembros TCP/IP mediante el Coordinador sin editar XMLs. |
| **Consistencia** | Eventual por versión (`version` + verificación de integridad SHA-256 del snapshot). | Distribuida en el clúster Hazelcast; cada nodo enruta consultas y lecturas de particiones de forma transparente. |
| **Tolerancia a fallos y recuperación** | Cada nodo conserva copia local en disco (`current.manifest.json` y `vN.json.gz`) y descarga nuevas versiones al arrancar. | Si cae un worker, Hazelcast promueve las réplicas sin pérdida de datos. Si caen todos los workers, un nodo nuevo reconstruye el índice automáticamente desde el último snapshot del Coordinador. |
| **Contrato de búsqueda** | `QueryEngine` común: resultados, ordenación por `bookId`, filtros y paginación idénticos al Diseño B. | `QueryEngine` común: resultados, ordenación por `bookId`, filtros y paginación idénticos al Diseño A. |

---

## Requisitos y Compilación

* **Java JDK 21** o superior.
* **Apache Maven 3.9+**.
* **Python 3.10+** (opcional, únicamente para ejecutar los scripts de reconciliación y archivado de evidencias en `scripts/`, sin dependencias externas).
* Conexión a Internet para descargar libros reales desde `[https://www.gutenberg.org](https://www.gutenberg.org)` durante las pruebas manuales (los tests automatizados usan un servidor HTTP local simulado).

Para compilar todos los módulos, ejecutar la batería completa de tests unitarios y de integración, y generar el JAR ejecutable unificado:

```bash
mvn clean test package
```

Al finalizar con `BUILD SUCCESS`, el único artefacto necesario para desplegar cualquier nodo es:

```text
worker-node/target/search-cluster.jar
```

---

## Parámetros de Arranque (`search-cluster.jar`)

El mismo JAR levanta tanto el Coordinador como cualquier Worker según los argumentos recibidos (o sus variables de entorno equivalentes):

| Flag CLI | Variable de entorno | Valores / Formato | Descripción |
| :--- | :--- | :--- | :--- |
| `--role` | `SE_ROLE` | `coordinator` o lista (`ingest,index,search`) | Define si el proceso actúa como Coordinador o como Worker con uno o varios roles activos. |
| `--design` | `SE_DESIGN` | `A` \| `B` | Selecciona la arquitectura del Worker (`A` = snapshots replicados, `B` = índice particionado en Hazelcast). |
| `--port` | `SE_PORT` | Puerto TCP (defecto `7000` coord, `8081` worker) | Puerto HTTP donde escucha el nodo. |
| `--coordinator` | `SE_COORDINATOR_URL` | URL (ej. `[http://10.22.1.10:7000](http://10.22.1.10:7000)`) | Dirección del Coordinador (requerido en nodos Worker). |
| `--consul-host` | `SE_CONSUL_HOST` | Host o URL (ej. `10.22.1.10:8500`) | *(Opcional)* Registra dinámicamente el worker en Consul como `search-service` mientras el rol `SEARCH` esté activo. |
| `--data-dir` | `SE_DATA_DIR` | Ruta de directorio (ej. `data/w1`) | Directorio local donde el nodo persiste documentos, snapshots o logs de eventos (`logs/events.jsonl`). |
| `--gutenberg-url` | `SE_GUTENBERG_URL` | URL base (defecto `[https://www.gutenberg.org](https://www.gutenberg.org)`) | Permite apuntar a un mirror local en pruebas sin acceso externo. |

> **Nota sobre Hazelcast (`--design=B`):** El JAR incluye la configuración base embebida (`search-cluster-design-b`) y configura automáticamente tanto la interfaz de red física como la lista de miembros TCP/IP a través del Coordinador. Si deseas sobrescribir parámetros avanzados de Hazelcast, puedes definir la variable de entorno `HAZELCAST_CONFIG=/ruta/hazelcast.xml`.

---

## Referencia de Endpoints HTTP

### API Pública de Búsqueda (Nodos con rol `SEARCH`)

* **`GET /api/search`**
    * **Parámetros de consulta:**
        * `q` *(obligatorio)*: término a buscar (no vacío).
        * `author` *(opcional)*: filtro parcial insensible a mayúsculas sobre el autor.
        * `language` *(opcional)*: filtro exacto insensible a mayúsculas sobre el idioma (ej. `English`).
        * `year` *(opcional)*: año de publicación (`1`–`3000`).
        * `offset` *(opcional, defecto `0`)*: desplazamiento para paginación (`>= 0`).
        * `limit` *(opcional, defecto `20`)*: máximo de resultados por página (`1`–`100`).
    * **Cabeceras de respuesta:** `X-Request-Id`, `X-Backend-Node`, `X-Index-Version`.
    * **Ejemplo de respuesta (`200 OK`):**
      ```json
      {
        "query": "rabbit",
        "filters": {},
        "total": 1,
        "offset": 0,
        "limit": 20,
        "results": [
          {
            "bookId": 11,
            "title": "Alice's Adventures in Wonderland",
            "author": "Lewis Carroll",
            "language": "English",
            "year": 2008
          }
        ]
      }
      ```

### API Interna de Control y Observabilidad

* **`GET /internal/health/ready`**: Devuelve `200 OK` cuando el nodo tiene el índice cargado/sincronizado y está listo para atender búsquedas (`503` en caso contrario).
* **`POST /internal/ingest`**: Solicita la descarga e ingesta de uno o varios libros (`{"book_ids":[11,84]}`).
* **`POST /internal/index`**: Solicita la indexación de libros ya almacenados (`{"book_ids":[11,84]}`). La ingesta encadena automáticamente la indexación al completarse.
* **`GET /internal/roles`** / **`PUT /internal/roles`**: Consulta o reconfigura en caliente los roles del worker (`{"roles":"index,search"}`) sin reiniciar el proceso.
* **`GET /internal/index/status`**: Muestra el diseño activo, versión del índice, documentos indexados, términos totales (Diseño B) o hash SHA-256 del snapshot (Diseño A).
* **`GET /internal/cluster/partitions`**: Muestra la topología de particiones y el propietario en el anillo Hazelcast (Diseño B) o la versión del snapshot activo (Diseño A).
* **`GET /internal/cluster/hazelcast-members`** / **`POST /internal/cluster/hazelcast-members`**: Registro de IPs activas del clúster Hazelcast gestionado por el Coordinador.
* **`GET /internal/inventory?verify=true`**: Inventario completo del Coordinador con verificación de checksums en disco (usado por `scripts/reconcile.py`).
* **`GET /internal/events`**: Devuelve el flujo de eventos estructurados del nodo en formato `application/x-ndjson`.

---

## Guía Paso a Paso para Verificar que Todo Funciona en Local

Sigue estos pasos en orden para validar de principio a fin la compilación, el **Diseño B** (clúster, paridad de búsqueda, cambio dinámico de roles, caída de nodo y recuperación desde cero) y el **Diseño A**.

### Paso 0: Compilar y ejecutar los tests automatizados

```bash
mvn clean test package
```

Verifica que todos los módulos terminan en `SUCCESS` (incluidos `DesignBIntegrationTest` y `DesignBRecoveryIntegrationTest`) y que existe `worker-node/target/search-cluster.jar`.

---

### Paso 1: Arrancar un clúster local en Diseño B (Coordinador + 2 Workers)

Se levantan tres procesos independientes:
* **Coordinador** en el puerto `8080`.
* **Worker 1 (`W1`)** en el puerto `8081` con todos los roles (`ingest,index,search`).
* **Worker 2 (`W2`)** en el puerto `8082` exclusivamente como nodo de consulta (`search`).

**En Linux / macOS (Bash):**
```bash
rm -rf local-test && mkdir -p local-test
JAR="worker-node/target/search-cluster.jar"

java -jar "$JAR" --role=coordinator --port=8080 --data-dir=local-test/coord > local-test/coord.log 2>&1 &
sleep 2

java -jar "$JAR" --design=B --role=ingest,index,search --port=8081 --coordinator=http://127.0.0.1:8080 --data-dir=local-test/w1 > local-test/w1.log 2>&1 &
java -jar "$JAR" --design=B --role=search --port=8082 --coordinator=http://127.0.0.1:8080 --data-dir=local-test/w2 > local-test/w2.log 2>&1 &

# Esperar ~8 segundos a que Hazelcast forme el clúster de 2 miembros (puertos 5701 y 5702)
sleep 8

curl -s http://127.0.0.1:8081/internal/roles && echo
curl -s http://127.0.0.1:8082/internal/roles && echo
```

**En Windows (PowerShell):**
```powershell
Remove-Item -Recurse -Force local-test -ErrorAction SilentlyContinue
New-Item -ItemType Directory -Force local-test | Out-Null
$jar = "worker-node\target\search-cluster.jar"

Start-Process java -ArgumentList "-jar", $jar, "--role=coordinator", "--port=8080", "--data-dir=local-test\coord" -RedirectStandardOutput local-test\coord.log -RedirectStandardError local-test\coord.err.log -WindowStyle Hidden
Start-Sleep -Seconds 2

Start-Process java -ArgumentList "-jar", $jar, "--design=B", "--role=ingest,index,search", "--port=8081", "--coordinator=http://127.0.0.1:8080", "--data-dir=local-test\w1" -RedirectStandardOutput local-test\w1.log -RedirectStandardError local-test\w1.err.log -WindowStyle Hidden
Start-Process java -ArgumentList "-jar", $jar, "--design=B", "--role=search", "--port=8082", "--coordinator=http://127.0.0.1:8080", "--data-dir=local-test\w2" -RedirectStandardOutput local-test\w2.log -RedirectStandardError local-test\w2.err.log -WindowStyle Hidden

Start-Sleep -Seconds 8

(Invoke-WebRequest -Uri "http://127.0.0.1:8081/internal/roles" -UseBasicParsing).Content
(Invoke-WebRequest -Uri "http://127.0.0.1:8082/internal/roles" -UseBasicParsing).Content
```

**Resultado esperado:**
* `8081` responde `{"roles":["INDEX","INGEST","SEARCH"]}`.
* `8082` responde `{"roles":["SEARCH"]}`.

---

### Paso 2: Ingestar, indexar y consultar libros reales en Diseño B

Se descargan e indexan los libros **11** (*Alice's Adventures in Wonderland*) y **84** (*Frankenstein*) desde Project Gutenberg, y se comprueba que ambos nodos devuelven exactamente el mismo JSON.

**En Linux / macOS (Bash):**
```bash
curl -s -X POST http://127.0.0.1:8081/internal/ingest -H "Content-Type: application/json" -d '{"book_ids":[11,84]}' && echo

until [ "$(curl -s -o /dev/null -w '%{http_code}' http://127.0.0.1:8081/internal/health/ready)" = "200" ] && \
      [ "$(curl -s -o /dev/null -w '%{http_code}' http://127.0.0.1:8082/internal/health/ready)" = "200" ]; do
  sleep 1
done

curl -s http://127.0.0.1:8082/internal/index/status && echo
curl -s http://127.0.0.1:8082/internal/cluster/partitions && echo

S1=$(curl -s "http://127.0.0.1:8081/api/search?q=rabbit")
S2=$(curl -s "http://127.0.0.1:8082/api/search?q=rabbit")
[ "$S1" = "$S2" ] && echo "OK: Resultados idénticos entre W1 y W2"
echo "$S1"

curl -s "http://127.0.0.1:8082/api/search?q=monster&author=Shelley&language=English" && echo
```

**En Windows (PowerShell):**
```powershell
Invoke-RestMethod -Uri "http://127.0.0.1:8081/internal/ingest" -Method Post -ContentType "application/json" -Body '{"book_ids":[11,84]}'

do {
    Start-Sleep -Seconds 1
    $r1 = try { (Invoke-WebRequest -Uri "http://127.0.0.1:8081/internal/health/ready" -UseBasicParsing).StatusCode } catch { 0 }
    $r2 = try { (Invoke-WebRequest -Uri "http://127.0.0.1:8082/internal/health/ready" -UseBasicParsing).StatusCode } catch { 0 }
} while ($r1 -ne 200 -or $r2 -ne 200)

(Invoke-WebRequest -Uri "http://127.0.0.1:8082/internal/index/status" -UseBasicParsing).Content
(Invoke-WebRequest -Uri "http://127.0.0.1:8082/internal/cluster/partitions" -UseBasicParsing).Content

$s1 = (Invoke-WebRequest -Uri "http://127.0.0.1:8081/api/search?q=rabbit" -UseBasicParsing).Content
$s2 = (Invoke-WebRequest -Uri "http://127.0.0.1:8082/api/search?q=rabbit" -UseBasicParsing).Content
"Resultados idénticos entre W1 y W2: $($s1 -eq $s2)"
$s1

(Invoke-WebRequest -Uri "http://127.0.0.1:8082/api/search?q=monster&author=Shelley&language=English" -UseBasicParsing).Content
```

**Resultado esperado:**
* `/internal/index/status` muestra `"design":"B"`, `"ready":true`, `"version":2`, `"cluster_members":2` y `"documents":{"11":"indexed","84":"indexed"}`.
* `W1` y `W2` devuelven exactamente la misma cadena JSON.

---

### Paso 3: Cambio dinámico de roles y tolerancia a fallos (Diseño B)

Se reconfiguran los roles de `W2` en caliente mediante `PUT /internal/roles` y se detiene abruptamente `W1` (`--port=8081`) para comprobar que Hazelcast mantiene disponibles todos los términos y documentos en `W2`.

**En Linux / macOS (Bash):**
```bash
curl -s -X PUT http://127.0.0.1:8082/internal/roles -H "Content-Type: application/json" -d '{"roles":"index,search"}' && echo

pkill -f -- "--port=8081"
sleep 3

curl -s http://127.0.0.1:8082/internal/index/status && echo
curl -s "http://127.0.0.1:8082/api/search?q=rabbit" && echo
curl -s "http://127.0.0.1:8082/api/search?q=frankenstein" && echo
```

**En Windows (PowerShell):**
```powershell
Invoke-RestMethod -Uri "http://127.0.0.1:8082/internal/roles" -Method Put -ContentType "application/json" -Body '{"roles":"index,search"}'
(Invoke-WebRequest -Uri "http://127.0.0.1:8082/internal/roles" -UseBasicParsing).Content

Get-CimInstance Win32_Process -Filter "Name = 'java.exe'" |
    Where-Object { $_.CommandLine -like "*--port=8081*" } |
    ForEach-Object { Stop-Process -Id $_.ProcessId -Force }
Start-Sleep -Seconds 3

(Invoke-WebRequest -Uri "http://127.0.0.1:8082/internal/index/status" -UseBasicParsing).Content
(Invoke-WebRequest -Uri "http://127.0.0.1:8082/api/search?q=rabbit" -UseBasicParsing).Content
(Invoke-WebRequest -Uri "http://127.0.0.1:8082/api/search?q=frankenstein" -UseBasicParsing).Content
```

**Resultado esperado:**
* `/internal/roles` en `8082` devuelve `{"roles":["SEARCH","INDEX"]}`.
* Tras caer `W1`, `/internal/index/status` en `8082` refleja `"cluster_members":1` y ambos libros (`11` y `84`) siguen devolviendo resultados sin pérdida de datos.

---

### Paso 4: Caída total de workers y recuperación automática (Diseño B)

Se detiene también `W2` (`--port=8082`) de modo que no quede ningún miembro de Hazelcast vivo, y se arranca un nuevo nodo **`W3`** (`--port=8083`) con un directorio de datos vacío para verificar que recupera el índice completo desde los snapshots del Coordinador.

**En Linux / macOS (Bash):**
```bash
pkill -f -- "--port=8082"
sleep 2

java -jar "worker-node/target/search-cluster.jar" --design=B --role=search --port=8083 --coordinator=http://127.0.0.1:8080 --data-dir=local-test/w3 > local-test/w3.log 2>&1 &

until [ "$(curl -s -o /dev/null -w '%{http_code}' http://127.0.0.1:8083/internal/health/ready)" = "200" ]; do
  sleep 1
done

curl -s http://127.0.0.1:8083/internal/index/status && echo
curl -s "http://127.0.0.1:8083/api/search?q=rabbit" && echo
curl -s "http://127.0.0.1:8083/api/search?q=frankenstein" && echo
```

**En Windows (PowerShell):**
```powershell
Get-CimInstance Win32_Process -Filter "Name = 'java.exe'" |
    Where-Object { $_.CommandLine -like "*--port=8082*" } |
    ForEach-Object { Stop-Process -Id $_.ProcessId -Force }
Start-Sleep -Seconds 2

$jar = "worker-node\target\search-cluster.jar"
Start-Process java -ArgumentList "-jar", $jar, "--design=B", "--role=search", "--port=8083", "--coordinator=http://127.0.0.1:8080", "--data-dir=local-test\w3" -RedirectStandardOutput local-test\w3.log -RedirectStandardError local-test\w3.err.log -WindowStyle Hidden

do {
    Start-Sleep -Seconds 1
    $r3 = try { (Invoke-WebRequest -Uri "http://127.0.0.1:8083/internal/health/ready" -UseBasicParsing).StatusCode } catch { 0 }
} while ($r3 -ne 200)

(Invoke-WebRequest -Uri "http://127.0.0.1:8083/internal/index/status" -UseBasicParsing).Content
(Invoke-WebRequest -Uri "http://127.0.0.1:8083/api/search?q=rabbit" -UseBasicParsing).Content
(Invoke-WebRequest -Uri "http://127.0.0.1:8083/api/search?q=frankenstein" -UseBasicParsing).Content
```

**Resultado esperado:**
* `W3` pasa a `"ready":true` con `"version":2`, `"indexed_terms":8033` y ambos documentos restaurados sin necesidad de volver a descargar ni indexar los libros.

---

### Paso 5: Validar el Diseño A con el mismo `search-cluster.jar`

Se detiene el clúster del Diseño B y se arranca un entorno limpio en modo `--design=A` para verificar la sincronización de snapshots versionados y la equivalencia exacta de respuestas.

**En Linux / macOS (Bash):**
```bash
pkill -f "search-cluster.jar" || true
rm -rf local-test && mkdir -p local-test
JAR="worker-node/target/search-cluster.jar"

java -jar "$JAR" --role=coordinator --port=8090 --data-dir=local-test/coordA > local-test/coordA.log 2>&1 &
sleep 2
java -jar "$JAR" --design=A --role=ingest,index,search --port=8091 --coordinator=http://127.0.0.1:8090 --data-dir=local-test/wA > local-test/wA.log 2>&1 &
sleep 2

curl -s -X POST http://127.0.0.1:8091/internal/ingest -H "Content-Type: application/json" -d '{"book_ids":[11,84]}' && echo

until curl -s http://127.0.0.1:8091/internal/index/status | grep -q '"version":2'; do
  sleep 1
done

curl -s http://127.0.0.1:8091/internal/index/status && echo
curl -s "http://127.0.0.1:8091/api/search?q=rabbit" && echo
curl -s "http://127.0.0.1:8091/api/search?q=monster&author=Shelley&language=English" && echo
```

**En Windows (PowerShell):**
```powershell
Get-CimInstance Win32_Process -Filter "Name = 'java.exe'" |
    Where-Object { $_.CommandLine -like "*search-cluster.jar*" } |
    ForEach-Object { Stop-Process -Id $_.ProcessId -Force }

Start-Sleep -Seconds 1
Remove-Item -Recurse -Force local-test -ErrorAction SilentlyContinue
New-Item -ItemType Directory -Force local-test | Out-Null

$jar = "worker-node\target\search-cluster.jar"
Start-Process java -ArgumentList "-jar", $jar, "--role=coordinator", "--port=8090", "--data-dir=local-test\coordA" -RedirectStandardOutput local-test\coordA.log -RedirectStandardError local-test\coordA.err.log -WindowStyle Hidden
Start-Sleep -Seconds 2
Start-Process java -ArgumentList "-jar", $jar, "--design=A", "--role=ingest,index,search", "--port=8091", "--coordinator=http://127.0.0.1:8090", "--data-dir=local-test\wA" -RedirectStandardOutput local-test\wA.log -RedirectStandardError local-test\wA.err.log -WindowStyle Hidden
Start-Sleep -Seconds 2

Invoke-RestMethod -Uri "http://127.0.0.1:8091/internal/ingest" -Method Post -ContentType "application/json" -Body '{"book_ids":[11,84]}'

do {
    Start-Sleep -Seconds 1
    $statusA = try { (Invoke-WebRequest -Uri "http://127.0.0.1:8091/internal/index/status" -UseBasicParsing).Content } catch { "" }
} while ($statusA -notlike '*"version":2*')

$statusA
(Invoke-WebRequest -Uri "http://127.0.0.1:8091/api/search?q=rabbit" -UseBasicParsing).Content
(Invoke-WebRequest -Uri "http://127.0.0.1:8091/api/search?q=monster&author=Shelley&language=English" -UseBasicParsing).Content
```

---

### Paso 6: Limpieza de procesos locales

**En Linux / macOS (Bash):**
```bash
pkill -f "search-cluster.jar" || true
rm -rf local-test
```

**En Windows (PowerShell):**
```powershell
Get-CimInstance Win32_Process -Filter "Name = 'java.exe'" |
    Where-Object { $_.CommandLine -like "*search-cluster.jar*" } |
    ForEach-Object { Stop-Process -Id $_.ProcessId -Force }
Remove-Item -Recurse -Force local-test -ErrorAction SilentlyContinue
```

---

## Despliegue Multi-Máquina en Laboratorio y Evidencias

Para ejecutar el clúster distribuido entre varios ordenadores físicos del laboratorio, solo necesitas copiar **`search-cluster.jar`** en cada máquina y asegurarte de que están abiertos los puertos HTTP configurados (`7000`, `8081`, `8082`...) y el puerto TCP **`5701`** para la comunicación interna de Hazelcast.

### 1. Arranque de nodos en distintas máquinas

Suponiendo que el **PC 1** (`10.22.1.10`) aloja el Coordinador (y opcionalmente Consul + Nginx) y los **PC 2** (`10.22.1.11`) y **PC 3** (`10.22.1.12`) ejecutan los Workers:

* **En PC 1 (Coordinador):**
  ```bash
  java -jar search-cluster.jar --role=coordinator --port=7000 --data-dir=data/coord
  ```

* **En PC 2 (Worker 1 — Diseño B con todos los roles):**
  ```bash
  java -jar search-cluster.jar --design=B --role=ingest,index,search --port=8081 --coordinator=http://10.22.1.10:7000 --data-dir=data/w1
  ```

* **En PC 3 (Worker 2 — Diseño B con todos los roles):**
  ```bash
  java -jar search-cluster.jar --design=B --role=ingest,index,search --port=8082 --coordinator=http://10.22.1.10:7000 --data-dir=data/w2
  ```

*(Para probar el **Diseño A** en las mismas máquinas, basta con sustituir `--design=B` por `--design=A` y usar directorios `--data-dir` limpios).*

### 2. Balanceador Nginx y Consul (Opcional en el nodo de entrada)

Si se utiliza Consul y `consul-template` junto con `deploy/design_b/nginx.conf.ctmpl`:
1. Añade `--consul-host=10.22.1.10:8500` al arrancar cada Worker. Cada nodo registrará automáticamente su IP física y puerto bajo el servicio `search-service` mientras tenga activo el rol `SEARCH`, y se dará de baja automáticamente si desactiva dicho rol o se detiene el proceso.
2. El gateway Nginx expondrá únicamente `/api/search` en el puerto `8080` y bloqueará cualquier acceso externo a `/internal/` (`403 Forbidden`).

### 3. Reconciliación de integridad y archivado de ejecuciones (`scripts/`)

Para verificar que no existe pérdida de datos, divergencia de índice ni trabajo duplicado durante una prueba de carga o caída de nodo, y guardar la evidencia en `docs/evidence/runs/`:

```bash
# 1. Tomar capturas del estado antes, durante y después de provocar el fallo
python3 scripts/reconcile.py snapshot --label before --coordinator http://10.22.1.10:7000 --workers http://10.22.1.11:8081,http://10.22.1.12:8082 --out evidence
# ... provocar caída de nodo o cambio de roles y esperar recuperación ...
python3 scripts/reconcile.py snapshot --label during --coordinator http://10.22.1.10:7000 --workers http://10.22.1.11:8081,http://10.22.1.12:8082 --out evidence
python3 scripts/reconcile.py snapshot --label after  --coordinator http://10.22.1.10:7000 --workers http://10.22.1.11:8081,http://10.22.1.12:8082 --out evidence

# 2. Generar el informe de reconciliación (código de salida 0 = sin pérdida ni divergencia)
python3 scripts/reconcile.py report "evidence/*.json" --out evidence/reconciliation.md

# 3. Reunir los logs logs/events.jsonl de todos los nodos en data/ y archivar la ejecución
python3 scripts/collect_run.py --run-id B-20261210-1 --design B --note "prueba multi-maquina con caida de worker"
```