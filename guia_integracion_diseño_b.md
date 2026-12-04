# Guía de Integración y Ejecución — Diseño B (Hazelcast + Consul + Nginx)

Esta guía resume el contrato de datos compartido en `common` y los pasos para levantar la infraestructura distribuida en memoria del **Diseño B**.

---

## 1. Requisitos tras hacer `git pull`

Cada vez que haya cambios en el módulo `common`, ejecuta desde la raíz del proyecto:

```cmd
mvn clean install -DskipTests
```

En IntelliJ IDEA, abre la pestaña lateral **Maven** y pulsa **Reload All Maven Projects** para que `indexing-service`, `search-service` y `control-module` reconozcan las clases nuevas.

---

## 2. Contrato de datos en `common` (Hazelcast en RAM)

El clúster comparte dos mapas distribuidos gestionados mediante `org.ulpgc.bigdata.hazelcast.HazelcastClusterManager`:

* **`distributed-inverted-index`** (`IMap<String, List<Posting>>`):
  * **Clave:** término normalizado en minúsculas (`String`).
  * **Valor:** lista de `org.ulpgc.bigdata.model.Posting` (`documentId`, `termFrequency`, `positions`).
* **`distributed-doc-metadata`** (`IMap<String, DocumentMetadata>`):
  * **Clave:** `documentId` (`String`).
  * **Valor:** `org.ulpgc.bigdata.model.DocumentMetadata` (`documentId`, `title`, `author`, `language`, `year`, `wordCount`).

### Ejemplo de escritura desde `indexing-service`

Al arrancar el indexador en modo Diseño B, instancia `HazelcastClusterManager` (se unirá automáticamente al mismo clúster en el puerto `5703`) y rellena ambos mapas:

```java
HazelcastClusterManager clusterManager = new HazelcastClusterManager("deploy/design_b/hazelcast.xml");

IMap<String, List<Posting>> invertedIndex = clusterManager.getTypedInvertedIndexMap();
IMap<String, DocumentMetadata> docMetadata = clusterManager.getTypedDocMetadataMap();

// 1. Guardar metadatos del documento
docMetadata.put(docId, new DocumentMetadata(docId, title, author, language, year, wordCount));

// 2. Actualizar postings por cada término (normalizado en minúsculas)
// Nota: Si varios hilos o nodos indexan a la vez, usar locks por clave o EntryProcessor.
```

> **Nota para pruebas:** Mientras `indexing-service` no esté conectado, `DesignBSearchNode` carga 3 documentos de ejemplo (`doc_1`, `doc_2`, `doc_3`) mediante `seedSampleDataIfEmpty(...)`. Cuando la indexación real esté lista, basta con comentar esa llamada.

---

## 3. Cómo levantar el clúster en local (Windows)

### Paso A: Infraestructura de descubrimiento y balanceo (Consul + Nginx)

1. **Terminal 1 — Arrancar Consul:**
   ```cmd
   C:\tools\cluster\consul.exe agent -dev
   ```

2. **Terminal 2 — Generar `nginx.conf`, arrancar Nginx y dejar Consul Template vigilando:**
   ```cmd
   taskkill /F /IM nginx.exe 2>nul
   C:\tools\cluster\consul-template.exe -template="deploy\design_b\nginx.conf.ctmpl:deploy\design_b\nginx.conf" -once
   start "" C:\tools\cluster\nginx\nginx.exe -p C:\tools\cluster\nginx -c "%CD%\deploy\design_b\nginx.conf"
   C:\tools\cluster\consul-template.exe -template="deploy\design_b\nginx.conf.ctmpl:deploy\design_b\nginx.conf:deploy\design_b\reload_nginx.bat"
   ```

### Paso B: Arrancar nodos de búsqueda (`search-service`)

Ejecuta `org.ulpgc.bigdata.search.DesignBSearchNode` en IntelliJ IDEA:
* **Nodo 1:** sin argumentos (arranca en HTTP `8081` y Hazelcast `5701`).
* **Nodo 2:** pasando `8082` en *Program arguments* (arranca en HTTP `8082` y Hazelcast `5702`).

Ambos nodos se autorregistran en Consul (`ConsulServiceRegistry`) y Nginx actualiza su *upstream* automáticamente.

---

## 4. Endpoints disponibles

### Públicos (a través de Nginx en `http://127.0.0.1:8080`)
* `GET /api/search?q=<terminos>&author=<autor>&language=<idioma>&year=<año>&offset=<n>&limit=<n>`
  * Consulta los mapas distribuidos de Hazelcast, aplica los filtros de metadatos y ordena por relevancia (`score`).
* `GET /health`
  * Comprobación de estado del gateway Nginx.

### Internos (solo accesibles desde `127.0.0.1` en el puerto de cada nodo, ej. `8081`)
* `GET /internal/health/ready`: *Readiness check* usado por Consul (`200` si Hazelcast está activo).
* `GET /internal/cluster/status?term=bigdata`: Muestra miembros activos del clúster, tamaño de los mapas y qué nodo posee la partición del término.
* `GET /internal/toggle-ready`: Alterna entre `200 READY` y `503 NOT_READY` para probar el *failover* automático sin matar el proceso.