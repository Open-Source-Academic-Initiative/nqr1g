# nqr1g - OpenSAI
Cliente de consulta de contratación pública en Colombia.

## Cómo consultar

Seleccione **NIT o documento** si conoce el número. Escriba el NIT sin el dígito de verificación. Elija el año en que se firmó el contrato. Los registros sin fecha de firma quedan por fuera.

- **Nombre** busca el comienzo del nombre o de una palabra después de un espacio en la configuración predeterminada. **Nombre exacto** respeta las mayúsculas y la puntuación publicadas.
- **NIT o documento** compara el número con el dato publicado. Revise nombre, tipo documental y grupo. No atribuya el valor de una unión temporal a uno de sus integrantes.
- **SECOP I directo** permite contrastar la cobertura. Puede incluir varias filas por adjudicación y estados previos a la firma. Evite sumar los resultados de las dos vistas.
- **Consultar total** cuenta registros cuando hay más de una página. Una consulta parcial impide confirmar ausencias y totales.
- **Contrastar datos** abre una ficha de SECOP II con el proceso asociado al portafolio, el proveedor registrado y los integrantes publicados cuando hay datos suficientes.

En SECOP I el valor de Integrado puede coincidir con el presupuesto. Un cruce único permite distinguir presupuesto, cuantía de firma y valor con adiciones. Los valores ausentes aparecen como «Sin dato». En SECOP II, el valor de contrato no demuestra un pago.

Revise las fechas en **Fuentes y actualización**. El corte del portal puede estar desfasado. Consulte el expediente de origen para resolver discrepancias.

[Bitácora, evidencia y límites de la implementación](BITACORA.md)

## Pruebas y configuración

Use Python 3.12 en un entorno virtual. Las pruebas no consultan servicios externos.

```sh
python3 -m venv /tmp/nqr1g-venv
. /tmp/nqr1g-venv/bin/activate
python -m pip install --only-binary=:all: -r requirements.txt
python -m pip check
python -m unittest discover -s tests -v
GA4_MEASUREMENT_ID=off python nqr1g.py
```

Si dispone de la captura original, ejecute además el control de importes y empates. El control reemplaza el documento omitido en la captura por una clave común de prueba. El cruce en vivo exige el número y el tipo de documento publicados.

```sh
PYTHONPATH=. python tests/validar_corte.py ../auditoria-nqr1g-2026-12-19/evidencia
```

La ruta principal conserva `contratista`, `anio` y `page`. Admite `modo=nombre|exacto|nit`, `directa=1` y `total=1`. Use los enlaces generados para avanzar y retroceder. El cursor conserva fecha, fuente e identificador de la fila límite. Se comparan las marcas de actualización de las fuentes de la lista cuando existen. Las cuantías se contrastan por página. No hay una instantánea garantizada entre solicitudes. Los enlaces históricos con página sin cursor reconstruyen el prefijo y cuestan más.

| Variable | Predeterminado | Alcance |
| --- | --- | --- |
| `PER_PAGE` y `MAX_QUERY_WINDOW` | 50 y 5000 | Tamaño de página y límite de navegación |
| `MAX_CONCURRENT_REQUESTS` | 2 | Cupos de red por proceso |
| `REQUEST_BUDGET_SECONDS` | 30 | Plazo de búsqueda con reserva de respuesta de 1,5 s |
| `ROWS_PHASE_BUDGET_SECONDS` y `COUNT_PHASE_BUDGET_SECONDS` | 8 y 8 | Plazos por fase dentro del presupuesto |
| `SOCRATA_MAX_RETRIES` | 2 | Reintentos adicionales en fallas transitorias |
| `SOCRATA_APP_TOKEN` | Sin configurar | Token opcional de Socrata |
| `SOCRATA_SEARCH_MODE` | `exact_or_composed` | Prefijo de palabra. También admite `starts_with` y `contains` |
| `SOCRATA_USE_UNACCENT` | 0 | Al activarse puede equiparar la ñ y la n |

## Operación y reversión

El contenedor usa cuatro procesos del [servidor ASGI de Gunicorn](https://gunicorn.org/asgi/). Se crea un directorio temporal por arranque para las [métricas agregadas de Prometheus](https://prometheus.github.io/client_python/multiprocess/). Los circuitos, las cuotas y la caché de disponibilidad siguen siendo locales a cada proceso. El límite predeterminado es de ocho operaciones simultáneas contra el portal por contenedor.

- `/healthz` muestra el estado del proceso y la revisión.
- `/healthz/upstream` comprueba Integrado, Contratos Electrónicos y SECOP I directo. Informa los posibles desfases por separado.
- `/metrics` admite consultas locales. Revise `secop_searches_total`, `socrata_bytes_total`, `secop_stale_total`, latencias, fallos y aperturas de circuito. Un resultado completo indica que respondieron las fuentes de la lista. El contraste opcional tiene avisos independientes.

El flujo de GitHub incluido en esta revisión se activa al enviar cambios a `production`. Publica la imagen con la etiqueta `latest` y reinicia el servicio. Antes de promover una revisión, ejecute las pruebas y compruebe la imagen en un entorno de prueba. La automatización de estas comprobaciones se tramita por separado.

Antes de promover, confirme el puerto local 5000 y la unidad instalada. Para volver al código anterior, revierta el cambio mediante Git y ejecute el flujo autorizado con la revisión validada. Si se restaura una imagen por huella, compruebe la política de descarga de la unidad para evitar que vuelva a seleccionar `latest`.


## Despliegue local
```bash
docker build -t socrata-nqr1g-api .
docker run -d -p 5000:5000 --name contenedor-nqr1g socrata-nqr1g-api
```
## Ejecución con Podman

Ejecute estos comandos desde el proyecto.
```
podman build -t nqr1g .
podman run -d -p 5000:5000 --replace --name nqr1g nqr1g
```

Una vez desplegado el container, se puede visitar localmente en http://localhost:5000

## Operación local

Instale Podman en CentOS o RHEL con el siguiente comando.
```
sudo dnf install podman
```
Construya la imagen **nqr1g** desde el proyecto.
```
podman build -t nqr1g .
```
Detenga el contenedor con el siguiente comando.
```
podman stop nqr1g
```
Este comando elimina el contenedor detenido.
```
podman rm nqr1g
```
Compruebe el estado del contenedor.
```
podman ps
```
### Publicación con Apache
Puede dirigir el servidor virtual al puerto publicado del contenedor. Ejemplo para `/etc/httpd/conf.d/nqr1g.conf`.
```
<VirtualHost *:80>
    ServerName nqr1g.mydomain.com

    ProxyPreserveHost On
    ProxyPass        /  http://127.0.0.1:5000/
    ProxyPassReverse /  http://127.0.0.1:5000/

    ErrorLog /var/log/httpd/nqr1g.log
    CustomLog /var/log/httpd/nqr1g-access.log combined
</VirtualHost>
```
Reinicie Apache después de validar su configuración.
```
systemctl restart httpd
```
Cree un registro DNS de tipo A para `nqr1g.mydomain.com`.
