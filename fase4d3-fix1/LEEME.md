# SENTINEL 4D.3 FIX 1 · piloto de estabilidad (solo laboratorio)

El piloto anterior confirmó base, delta, reintento y recuperación SHA-256/SQLite
pero terminó con PILOT_DISABLED antes de confirmar la transferencia. El error
anterior no identifica qué capa rechazó la petición. No se ha demostrado su
causa exacta. El fix distingue las capas, comprueba versión en ambas y
conserva un checkpoint privado en una nueva prueba sintética.

**No es aún el failover de producción.** No toca DISCONNECTION,
SENTINEL-BACKUPS, el Worker principal, sesión de WhatsApp, datos reales,
secretos de producción ni archivos del teléfono ajenos a este piloto.
No se crea otro bucket ni se cambian los límites; la configuración de
Wrangler entregada es exactamente la anterior, con REPLICA_UPLOADS=disabled.
No se restablecen las cuotas acumuladas ni se borra ningún objeto.

### 1. Termux: validar solamente en una carpeta nueva

Descargar el ZIP en Download y ejecutar:
```bash
cd ~
unzip -o ~/storage/downloads/DISCONNECTION_Sentinel_Fase4D3_Fix1.zip
cd ~/sentinel-phase4d3-fix1
node --test coordinator/tests/*.test.mjs client/tests/*.test.mjs tests/*.test.mjs > fase4d3-fix1.log 2>&1
grep -E '^ℹ (tests|pass|fail)|^✖' fase4d3-fix1.log
```
Esperado: 115/115. No se ejecuta Wrangler ni se instala nada en Termux.
No se conecta a la nube y no se modifica el proyecto anterior.

### 2. Validación adicional en CI aislada (antes del siguiente despliegue)

El ZIP incluye .github/workflows/sentinel-runtime-4d3-fix1.yml y
coordinator/scripts/runtime-fix1.mjs. Subir el proyecto entero a un repositorio
de CI **separado del repo de despliegue**. Instalar Wrangler fijado en
package.json solo dentro del runner Linux y ejecutar el script. El workflow
es manual y no despliega, no inicia ningún bot, no usa credenciales de
Cloudflare y usa un nombre/bucket local distintos. El script valida un
reinicio real de workerd y fallo de red justo antes de liberar Oracle.
El script está preparado y sintácticamente comprobado, **no ejecutado**
en el entorno de creación porque Wrangler/workerd no están instalados.
No afirmar que la prueba real ya es verde; esperar su resultado.

### 3. Solo con autorización de despliegue después de CI

Actualizar exclusivamente estos archivos del repositorio
~/sentinel-pilot-deploy, cuyo remoto debe ser
https://github.com/Disconnection1/disconnection-sentinel-pilot.git:

- coordinator/src/pilot-policy.mjs -> src/pilot-policy.mjs
- coordinator/src/pilot-http.mjs -> src/pilot-http.mjs
- coordinator/src/pilot-index.mjs -> src/pilot-index.mjs
- coordinator/src/pilot-store.mjs -> src/pilot-store.mjs

Revisar diff, commit y push manualmente. No copiar el cliente, logs, SQLite,
checkpoints, tokens, el workflow ni el script de laboratorio al repo de
despliegue. No modificar wrangler.jsonc ni la clase/migración existentes.
Después comprobar en Cloudflare que el Worker piloto es el correcto,
recibe el 100% del tráfico y tiene ambos secretos y bindings originales,
PILOT_PROTOCOL sin cambios y REPLICA_UPLOADS=disabled. Mantener Workers Free
y revisar R2 Standard. No comprar servicios adicionales.

### 4. Solo después de autorización para una nueva prueba remota

La prueba anterior no puede reanudarse exactamente: la clave sintética
aleatoria y los datos se eliminaron al cerrar su directorio temporal.
Este fix abre **una campaña sintética nueva**, con otra clave, una nueva
generación de la cabeza existente y las mismas cuotas acumuladas. Se
conservan los objetos viejos aunque la política existente solo conserva los
dos últimos manifiestos de generaciones. No es recuperación de la anterior.

No regenerar ORACLE_TOKEN ni TERMUX_TOKEN. El cliente reutiliza el archivo
privado ~/.config/disconnection-sentinel-pilot-4d3/keys.json. Verificar
cuotas disponibles y dejar expirar cualquier permiso anterior (120 s).
Al habilitar explícitamente REPLICA_UPLOADS=enabled, esperar a que la
implementación esté estable y tenga el 100% del tráfico. Luego:

```bash
cd ~/sentinel-phase4d3-fix1
node piloto.mjs estado
node piloto.mjs estado-local
```
El estado remoto puede mostrar época 1 o 2 y 2 objetos usados; no debe haber
propietario vigente. No hay que resetear nada. La revisión debe ser FIX1,
la cabeza anterior puede estar presente. El estado local debe indicar que
no hay checkpoint. Iniciar una única campaña:
```bash
node piloto.mjs probar-fix
```
Esperado: SENTINEL 4D.3 FIX1 · PILOTO R2 OK. Si falla, detenerse y cambiar
REPLICA_UPLOADS=disabled; enviar el código de error sanitizado. No repetir
probar-fix si ya existe un checkpoint. Para inspección local sin red:
```bash
node piloto.mjs estado-local
```
Con autorización posterior, configuración corregida y piloto habilitado,
continuar la misma campaña mediante:
```bash
node piloto.mjs reanudar
```
Desactivar REPLICA_UPLOADS al terminar o ante cualquier fallo. No dejar
el piloto habilitado ni instalarlo bajo PM2. No hay reintentos de fondo.

### Qué cubre Fix 1

- Verifica revisión de Worker (cabecera) y DO (presupuesto) antes de
  mutaciones. Bloquea cualquier revisión anterior.
- Preflight de solo lectura con ambas credenciales, dos muestras de
  propietario/época/cabeza y 1,5 s entre ellas.
- Errores PILOT_EDGE_DISABLED / PILOT_DO_DISABLED; distingue protocolo
  incompatible o binding R2 ausente. Nunca imprime valores, URLs ni tokens.
- Solo un reintento acotado por fallo de red, indisponibilidad o HTTP 502/504
  en operaciones seguras e idempotentes; nunca reintenta una desactivación,
  un rechazo de autoridad, un fallo de integridad ni una cuota agotada.
  La liberación ambigua se reconcilia leyendo el estado.
- Checkpoint atómico privado (0600) con datos sintéticos cifrados, clave
  de ensayo, autoridad e IDs. No es una copia de seguridad de producción.
  La clave sintética está en el mismo archivo privado, no protege frente
  a quien pueda leer esa carpeta. El archivo no se sube a Git.
- Si el permiso vence se verifica lo ya confirmado sin reupload; si falta
  parte de la fase, permite hasta dos nuevas generaciones acotadas,
  solamente desde la cabeza conocida. Una autoridad/cabeza ajena bloquea
  la prueba. No se reinician cuotas. La primera copia puede quedar como
  huérfana y ocupa presupuesto. El servidor valida CAS antes de R2.
- El checkpoint se bloquea en caso de ejecución concurrente. Si una
  interrupción abrupta deja run-fix1.lock, no eliminarlo a ciegas: avisar
  con el código PILOT_CHECKPOINT_LOCKED; confirmar que el proceso ya salió
  antes de autorizar una limpieza manual del lock.
- Verifica cifrado, SQLite exacta, repetición de la misma base, cambio
  incremental, bloqueo del antiguo titular y nueva base confirmada.
  Las pruebas de la cola SQLite durable original permanecen intactas;
  la campaña Fix1 usa un checkpoint atómico de frames para reanudar.

Se mantienen 2 MiB, 16 objetos, 32 intentos por servidor, 64 lecturas,
256 RPC acumuladas y 80 solicitudes HTTP por ejecución del cliente.
Se aplican además las cotas de reanudación y las verificaciones del
presupuesto original. Estos límites no son un tope global de facturación.

Resultado local: 115 pruebas aprobadas. Pendiente: runtime Wrangler
real local en CI, retomar la prueba remota, confirmar la causa inicial.
