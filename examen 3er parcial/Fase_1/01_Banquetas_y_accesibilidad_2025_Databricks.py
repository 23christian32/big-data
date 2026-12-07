# Databricks notebook source
INTEGRANTES = "[ESCRIBE AQUÍ LOS NOMBRES DEL EQUIPO]"
print("Proyecto: Banquetas obstruidas y accesibilidad | Cohorte: altas de 2025 | Equipo:", INTEGRANTES)

# COMMAND ----------

# MAGIC %md
# MAGIC Registra los nombres del equipo y muestra el título del proyecto y el periodo de estudio.

# COMMAND ----------

# Identificadores oficiales que permiten reproducir la consulta.
print("Ficha: https://data.cityofnewyork.us/d/erm2-nwe9")
print("Endpoint JSON: https://data.cityofnewyork.us/resource/erm2-nwe9.json")
print("Alcance: dos extracciones temáticas; una sola base de origen.")

# COMMAND ----------

# MAGIC %md
# MAGIC Muestra la ficha oficial del conjunto NYC 311 y la URL de donde se extraen los registros.

# COMMAND ----------

from pathlib import Path
from pyspark.sql import Window, functions as F, types as T
import shutil


CATALOGO_PROYECTO = "movilidad_peatonal"
CATALOGO_EXISTENTE = ""   # Opcional: catálogo autorizado del workspace.
ESQUEMA_EXISTENTE = ""    # Opcional: por ejemplo "default", para compartir un esquema.
CAPTURA_FIJA = ""         # Opcional: ID impreso por una ejecución anterior.
NUEVA_CAPTURA = False     # True genera otra captura desde el ZIP de entrada o la API.
spark.conf.set("spark.sql.session.timeZone", "America/New_York")

# Databricks proporciona la sesión spark al conectar el notebook al cómputo.
print("Versión de Spark:", spark.version)
spark.sql("SELECT current_catalog() AS catalogo, current_schema() AS esquema").show(truncate=False)

# COMMAND ----------

# MAGIC %md
# MAGIC Importa las herramientas de PySpark, configura la zona horaria de Nueva York y muestra el catálogo y esquema activos.

# COMMAND ----------

def ident(nombre):
    """Protege un nombre de Unity Catalog que puede contener espacios o guiones."""
    return "`" + nombre.replace("`", "``") + "`"

catalogo_actual = spark.sql("SELECT current_catalog() AS nombre").first()["nombre"]
if CATALOGO_EXISTENTE or ESQUEMA_EXISTENTE:
    catalogo = CATALOGO_EXISTENTE or catalogo_actual
else:
    try:
        spark.sql(f"CREATE CATALOG IF NOT EXISTS {ident(CATALOGO_PROYECTO)}")
        catalogo = CATALOGO_PROYECTO
    except Exception as error_catalogo:
        catalogo = catalogo_actual
        print("Se usará el catálogo actual porque no se pudo crear el del proyecto.")
        print(str(error_catalogo).splitlines()[0][:350])

capas = {capa: ESQUEMA_EXISTENTE or capa for capa in ("bronze", "silver", "gold")}
if not ESQUEMA_EXISTENTE:
    for esquema in capas.values():
        spark.sql(f"CREATE SCHEMA IF NOT EXISTS {ident(catalogo)}.{ident(esquema)}")
print("Catálogo del proyecto:", catalogo)
print("Esquemas de trabajo:", capas)

# COMMAND ----------

# MAGIC %md
# MAGIC Selecciona el catálogo de trabajo y crea los esquemas Bronze, Silver y Gold según los permisos disponibles.

# COMMAND ----------

def tabla(capa, nombre):
    return ".".join(map(ident, [catalogo, capas[capa], f"peaton311_{capa}_{nombre}"]))

nombre_volumen = "archivos_peaton_311"
volumen_sql = ".".join(map(ident, [catalogo, capas["bronze"], nombre_volumen]))
spark.sql(f"CREATE VOLUME IF NOT EXISTS {volumen_sql}")
volumen = Path("/Volumes") / catalogo / capas["bronze"] / nombre_volumen
entrada = volumen / "entrada"
crudos = volumen / "crudos"
for carpeta in (entrada, crudos):
    carpeta.mkdir(parents=True, exist_ok=True)
zip_subido = entrada / "nyc311_2025.zip"
print("Sube aquí el ZIP si tu workspace restringe la API:", zip_subido)

# COMMAND ----------

# MAGIC %md
# MAGIC Crea el Volume y sus carpetas para la captura. Imprime la ruta donde puede cargarse el ZIP.

# COMMAND ----------

"""Descarga las dos extracciones de NYC 311. Python 3.9+; solo biblioteca estándar."""
from collections import Counter
from datetime import datetime, timezone
from hashlib import sha256
from pathlib import Path
from tempfile import TemporaryDirectory
from urllib.error import HTTPError, URLError
from urllib.parse import urlencode
from urllib.request import Request, urlopen
from zipfile import ZipFile, ZIP_DEFLATED
import json
import os
import re
import time
import uuid

API = "https://data.cityofnewyork.us/resource/erm2-nwe9.json"
CAMPOS = ("unique_key created_date closed_date agency complaint_type descriptor location_type "
          "incident_zip borough community_board latitude longitude status resolution_description").split()
TIPOS = {"banquetas": "Banqueta", "obstrucciones": "Obstrucción"}
PAGINA = 5000
PALABRAS = ("SIDEWALK", "CURB", "OBSTRUCT")

# COMMAND ----------

# MAGIC %md
# MAGIC Define la URL de la API, las columnas requeridas, los dos tipos de reporte, las palabras de búsqueda y el tamaño de página.

# COMMAND ----------

def pedir(parametros, token=""):
    """Solicita una página JSON y devuelve sus bytes originales y sus registros."""
    cabeceras = {"Accept": "application/json", "User-Agent": "Proyecto-academico-NYC311/1.0"}
    if token:
        cabeceras["X-App-Token"] = token
    solicitud = Request(API + "?" + urlencode(parametros), headers=cabeceras)
    for intento in range(3):
        try:
            with urlopen(solicitud, timeout=95) as respuesta:
                datos = respuesta.read()
            filas = json.loads(datos)
            if not isinstance(filas, list):
                raise ValueError("SODA no devolvió una lista de registros.")
            return datos, filas
        except (HTTPError, URLError, TimeoutError, ConnectionError) as error:
            if isinstance(error, HTTPError) and error.code not in (408, 429, 500, 502, 503, 504):
                raise
            if intento == 2:
                raise
            time.sleep(3 * (2 ** intento))

# COMMAND ----------

# MAGIC %md
# MAGIC Define una función que solicita datos a SODA, conserva el JSON original y reintenta fallas transitorias.

# COMMAND ----------

def filtro_mes(numero):
    """Delimita un mes de altas mediante dos fechas sin solapamiento."""
    inicio = f"2025-{numero:02d}-01"
    fin = f"2025-{numero + 1:02d}-01" if numero < 12 else "2026-01-01"
    return f"created_date >= '{inicio}T00:00:00' AND created_date < '{fin}T00:00:00'"

def explorar(token, paquete):
    """Cuenta las categorías reales de 2025 y guarda las doce consultas de origen."""
    busqueda = " OR ".join(f"upper(complaint_type) like '%{p}%'" for p in PALABRAS)
    totales = Counter()
    for mes in range(1, 13):
        parametros = {
            "$select": "complaint_type,count(*) as n",
            "$where": f"{filtro_mes(mes)} AND ({busqueda})",
            "$group": "complaint_type",
            "$order": "complaint_type",
            "$limit": 50000,
        }
        datos, filas = pedir(parametros, token)
        if len(filas) == 50000:
            raise ValueError("El catálogo alcanzó el límite solicitado. Revisar la paginación de categorías.")
        paquete.writestr(f"exploracion/mes_{mes:02d}.json", datos)
        for fila in filas:
            totales[fila["complaint_type"]] += int(fila["n"])
    return totales

# COMMAND ----------

# MAGIC %md
# MAGIC Define los límites de cada mes y reúne los conteos de las categorías buscadas durante 2025.

# COMMAND ----------

def clasificar(etiqueta):
    """Asigna una fuente a una etiqueta observada y explica la decisión."""
    palabras = set(re.findall(r"[A-Z]+", etiqueta.upper()))
    superficie = bool(palabras & {"SIDEWALK", "CURB"})
    obstaculo = any(p.startswith("OBSTRUCT") for p in palabras)
    if obstaculo and palabras & {"STREET", "SIDEWALK", "CURB"}:
        return "obstrucciones", "La etiqueta identifica una obstrucción de calle, acera o bordillo.", False
    if obstaculo and palabras <= {"OBSTRUCTION", "OBSTRUCTIONS"}:
        return "obstrucciones", "Etiqueta genérica. Se exige evidencia adicional de calle o banqueta.", True
    if (superficie and palabras & {"CONDITION", "BROKEN", "DAMAGE", "DAMAGED", "DEFECT", "DEFECTIVE"}
            and not palabras & {"ROOT", "SEWER", "TREE"}):
        return "banquetas", "La etiqueta describe la condición física de la acera o el bordillo.", False
    return "", "Fuera de la definición operativa o categoría mixta sin atribución inequívoca.", False

def seleccionar_categorias(conteos):
    """Prepara la tabla de decisiones que acompaña a los archivos crudos."""
    decisiones = []
    for categoria, total in sorted(conteos.items()):
        fuente, motivo, acotar = clasificar(categoria)
        decisiones.append({
            "categoria": categoria, "n_2025": total, "fuente": fuente,
            "motivo": motivo, "acotar": acotar,
        })
        print(categoria, total, fuente or "Excluida", motivo, sep=" | ")
    return decisiones

# COMMAND ----------

# MAGIC %md
# MAGIC Define las reglas para clasificar las categorías y registrar cuáles se incluyen, se acotan o se excluyen.

# COMMAND ----------

def literal(valor):
    return "'" + valor.replace("'", "''") + "'"

def filtro_fuente(decisiones, fuente):
    """Traduce las categorías elegidas a la condición que se envía a SODA."""
    explicitas = [d["categoria"] for d in decisiones if d["fuente"] == fuente and not d["acotar"]]
    genericas = [d["categoria"] for d in decisiones if d["fuente"] == fuente and d["acotar"]]
    partes = []
    if explicitas:
        partes.append("complaint_type in (" + ",".join(map(literal, explicitas)) + ")")
    if genericas:
        # Un descriptor genérico, por sí solo, no ubica un objeto en el espacio peatonal.
        evidencia = ("upper(location_type) in ('STREET','SIDEWALK','STREET/SIDEWALK','ROADWAY','CURB') "
                     "OR upper(location_type) like '%SIDEWALK%' OR upper(descriptor) like '%SIDEWALK%' "
                     "OR upper(descriptor) like '%STREET OBSTRUCT%' OR upper(descriptor) like '%CURB%'")
        partes.append("(complaint_type in (" + ",".join(map(literal, genericas)) + f") AND ({evidencia}))")
    if not partes:
        raise ValueError(f"No se identificó la fuente {fuente}. Revisar la exploración: {decisiones}")
    return "(" + " OR ".join(partes) + ")"

# COMMAND ----------

# MAGIC %md
# MAGIC Construye el filtro SODA de cada fuente y añade una condición de ubicación o motivo a las obstrucciones genéricas.

# COMMAND ----------

def descargar_mes(paquete, fuente, mes, filtro, token):
    """Descarga un mes por páginas y verifica los registros frente al conteo de la API."""
    condicion = f"{filtro_mes(mes)} AND {filtro}"
    _, cuenta = pedir({"$select": "count(*) as n", "$where": condicion}, token)
    esperado = int(cuenta[0]["n"])
    paginas = []
    por_categoria = Counter()
    ultima_clave = None

    for offset in range(0, esperado, PAGINA):
        parametros = {
            "$select": ",".join(CAMPOS), "$where": condicion, "$order": "unique_key",
            "$limit": PAGINA, "$offset": offset,
        }
        datos, filas = pedir(parametros, token)
        if len(filas) != min(PAGINA, esperado - offset):
            raise ValueError(f"Cambió el número de filas de {fuente} en el mes {mes}. Repite la captura.")
        claves = [fila["unique_key"] for fila in filas]
        if claves != sorted(claves) or (ultima_clave is not None and claves[0] <= ultima_clave):
            raise ValueError(f"Orden inesperado en {fuente}, mes {mes}, offset {offset}.")
        ultima_clave = claves[-1]

        ruta = f"{fuente}/mes_{mes:02d}_offset_{offset:08d}.json"
        paquete.writestr(ruta, datos)
        paginas.append({"ruta": ruta, "filas": len(filas), "sha256": sha256(datos).hexdigest()})
        por_categoria.update(fila["complaint_type"] for fila in filas)
    return paginas, por_categoria

# COMMAND ----------

# MAGIC %md
# MAGIC Descarga un mes por páginas ordenadas por clave. Comprueba los conteos y registra la huella de cada página.

# COMMAND ----------

def descargar_fuente(paquete, fuente, decisiones, token):
    """Recorre los doce meses de una fuente y concilia sus categorías con la exploración."""
    filtro = filtro_fuente(decisiones, fuente)
    paginas = []
    por_categoria = Counter()
    for mes in range(1, 13):
        paginas_mes, conteos_mes = descargar_mes(paquete, fuente, mes, filtro, token)
        paginas.extend(paginas_mes)
        por_categoria.update(conteos_mes)

    total = sum(por_categoria.values())
    if total == 0:
        raise ValueError(f"Fuente sin filas: {fuente}. Revisa el filtro y la exploración.")
    for decision in decisiones:
        if decision["fuente"] == fuente and not decision["acotar"]:
            categoria = decision["categoria"]
            if por_categoria[categoria] != decision["n_2025"]:
                raise ValueError(f"La categoría {categoria} cambió durante la captura. Repite la descarga.")
    print(f"{TIPOS[fuente]}: {total:,} solicitudes en {len(paginas)} páginas.")
    return {"filtro": filtro, "total": total, "paginas": paginas, "por_categoria": dict(por_categoria)}

# COMMAND ----------

# MAGIC %md
# MAGIC Reúne las páginas de los doce meses y concilia por categoría las filas descargadas con la exploración.

# COMMAND ----------

def descargar(destino, token=""):
    """Guarda un ZIP completo con la exploración, las dos fuentes y su manifiesto."""
    destino = Path(destino)
    destino.parent.mkdir(parents=True, exist_ok=True)
    inicio = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    captura = f"{inicio}_{uuid.uuid4().hex[:8]}"

    with TemporaryDirectory(dir=destino.parent) as temporal:
        parcial = Path(temporal) / "captura.zip"
        with ZipFile(parcial, "w", compression=ZIP_DEFLATED) as paquete:
            conteos = explorar(token, paquete)
            print("Categoría | Reportes de 2025 | Fuente | Decisión")
            decisiones = seleccionar_categorias(conteos)
            fuentes = {}
            for fuente in TIPOS:
                fuentes[fuente] = descargar_fuente(paquete, fuente, decisiones, token)
            manifiesto = {
                "version": 1, "captura": captura, "api": API, "campos": CAMPOS,
                "decisiones": decisiones, "fuentes": fuentes,
                "fin_utc": datetime.now(timezone.utc).isoformat(),
            }
            paquete.writestr("manifiesto.json", json.dumps(manifiesto, ensure_ascii=False, indent=2))
        # El archivo de destino se reemplaza solo si ambas extracciones terminaron.
        parcial.replace(destino)
    return destino

# COMMAND ----------

# MAGIC %md
# MAGIC Define cómo generar el ZIP de captura con los archivos originales y un manifiesto de los filtros y conteos.

# COMMAND ----------

def guardar_captura_en_volumen(archivo_zip, carpeta_crudos):
    """Extrae páginas verificadas al Volume y escribe el manifiesto al terminar."""
    with ZipFile(archivo_zip) as paquete:
        datos = paquete.read("manifiesto.json")
        info = json.loads(datos)
        captura_valida = re.fullmatch(r"\d{8}T\d{6}Z_[a-f0-9]{8}", info["captura"])
        if (not captura_valida or info["version"] != 1 or info["api"] != API
                or info["campos"] != CAMPOS or set(info["fuentes"]) != set(TIPOS)):
            raise ValueError("El ZIP no corresponde a este proyecto.")

        ruta = carpeta_crudos / info["captura"]
        archivo_manifiesto = ruta / "manifiesto.json"
        if archivo_manifiesto.is_file():
            if archivo_manifiesto.read_bytes() != datos:
                raise ValueError("Dos manifiestos diferentes tienen el mismo ID.")
            return ruta

        for fuente, detalle in info["fuentes"].items():
            (ruta / fuente).mkdir(parents=True, exist_ok=True)
            for pagina in detalle["paginas"]:
                nombre = pagina["ruta"]
                if not re.fullmatch(fuente + r"/mes_\d{2}_offset_\d{8}\.json", nombre):
                    raise ValueError("Ruta de página inesperada.")
                contenido = paquete.read(nombre)
                if sha256(contenido).hexdigest() != pagina["sha256"]:
                    raise ValueError(f"La huella de {nombre} difiere del manifiesto.")
                (ruta / nombre).write_bytes(contenido)

        (ruta / "exploracion").mkdir(exist_ok=True)
        for mes in range(1, 13):
            nombre = f"exploracion/mes_{mes:02d}.json"
            (ruta / nombre).write_bytes(paquete.read(nombre))
        archivo_manifiesto.write_bytes(datos)
        return ruta

# COMMAND ----------

# MAGIC %md
# MAGIC Define cómo validar el ZIP, extraer los archivos al Volume y guardar el manifiesto al terminar.

# COMMAND ----------

def abrir_captura(carpeta_crudos, zip_entrada, captura_fija="", nueva_captura=False):
    """Elige un corte existente o adquiere los datos para crear uno."""
    if captura_fija:
        if not re.fullmatch(r"\d{8}T\d{6}Z_[a-f0-9]{8}", captura_fija):
            raise ValueError("ID de captura con formato inesperado.")
        ruta = carpeta_crudos / captura_fija
        if not (ruta / "manifiesto.json").is_file():
            raise FileNotFoundError(f"Captura incompleta o inexistente: {ruta}")
        return ruta

    completas = sorted(carpeta_crudos.glob("*/manifiesto.json"))
    if completas and not nueva_captura:
        return completas[-1].parent

    with TemporaryDirectory() as temporal:
        archivo = Path(temporal) / "captura.zip"
        if zip_entrada.is_file():
            shutil.copyfile(zip_entrada, archivo)
        else:
            try:
                descargar(archivo, os.environ.get("SOCRATA_APP_TOKEN", ""))
            except (HTTPError, URLError, TimeoutError, ConnectionError) as error:
                raise RuntimeError(
                    f"Falló la conexión a SODA ({error}). Ejecuta descargar_311.py en tu "
                    f"computadora, sube el ZIP a {zip_entrada} y repite esta etapa."
                ) from error
        return guardar_captura_en_volumen(archivo, carpeta_crudos)

# COMMAND ----------

# MAGIC %md
# MAGIC Define cómo elegir una captura existente, abrir el ZIP de entrada o consultar la API.

# COMMAND ----------

ruta_cruda = abrir_captura(crudos, zip_subido, CAPTURA_FIJA, NUEVA_CAPTURA)
manifiesto = json.loads((ruta_cruda / "manifiesto.json").read_text(encoding="utf-8"))
seleccion = []
for d in manifiesto["decisiones"]:
    fuente = d["fuente"]
    n_admitido = manifiesto["fuentes"][fuente]["por_categoria"].get(d["categoria"], 0) if fuente else 0
    seleccion.append((d["categoria"], d["n_2025"], TIPOS.get(fuente, "Excluida"), n_admitido, d["motivo"]))
display(spark.createDataFrame(seleccion, "categoria string, universo_2025 long, decision string, admitidos long, motivo string").orderBy("decision", "categoria"))
print("Captura:", manifiesto["captura"], "| Fin UTC:", manifiesto["fin_utc"])
for fuente, detalle in manifiesto["fuentes"].items():
    print(TIPOS[fuente], "| Filtro SODA:", detalle["filtro"], "| Filas:", detalle["total"])

# COMMAND ----------

# MAGIC %md
# MAGIC Abre la captura y muestra las categorías observadas, las decisiones de selección y los conteos de ambas fuentes.

# COMMAND ----------

def guardar_delta(df, capa, nombre):
    (df.write.format("delta").mode("overwrite").option("overwriteSchema", "true")
       .saveAsTable(tabla(capa, nombre)))
    return spark.table(tabla(capa, nombre))

# COMMAND ----------

# MAGIC %md
# MAGIC Define una función para guardar un DataFrame como tabla Delta y volver a consultarla.

# COMMAND ----------

esquema_crudo = T.StructType([T.StructField(k, T.StringType(), True) for k in CAMPOS])
bronze = {}
for fuente, detalle in manifiesto["fuentes"].items():
    # Usar la lista del manifiesto evita incorporar archivos de otra captura.
    rutas = [str(ruta_cruda / p["ruta"]) for p in detalle["paginas"]]
    if sum(p["filas"] for p in detalle["paginas"]) != detalle["total"]:
        raise ValueError(f"Manifiesto sin conciliación: {fuente}")
    for p in detalle["paginas"]:
        if sha256((ruta_cruda / p["ruta"]).read_bytes()).hexdigest() != p["sha256"]:
            raise ValueError(f"Archivo crudo alterado: {p['ruta']}")
    datos = spark.read.schema(esquema_crudo).option("multiLine", True).option("mode", "FAILFAST").json(rutas)
    n = datos.count()
    if n != detalle["total"]:
        raise ValueError(f"{fuente}: Spark leyó {n} registros y el manifiesto indica {detalle['total']}")
    bronze[fuente] = guardar_delta(datos, "bronze", fuente)
    print(tabla("bronze", fuente), "| filas:", n, "| archivos:", len(rutas))

# COMMAND ----------

# MAGIC %md
# MAGIC Lee las páginas JSON con un esquema de texto, verifica las filas del manifiesto y guarda las dos tablas Bronze.

# COMMAND ----------

df_banquetas = bronze["banquetas"]
df_obstrucciones = bronze["obstrucciones"]
df_banquetas.printSchema()
display(df_banquetas.select("unique_key", "created_date", "complaint_type", "borough").limit(5))
display(spark.sql(f"DESCRIBE HISTORY {tabla('bronze', 'banquetas')} LIMIT 1").select("version", "timestamp", "operation"))

# COMMAND ----------

# MAGIC %md
# MAGIC Muestra el esquema, una muestra de solicitudes y la última operación registrada en Delta.

# COMMAND ----------

LIMITES_DISTRITO = {"BRONX": 12, "BROOKLYN": 18, "MANHATTAN": 12, "QUEENS": 14, "STATEN ISLAND": 3}
SIN_BOROUGH = "SIN ASIGNAR"

filas_distritos = []
for municipio, limite in LIMITES_DISTRITO.items():
    for numero in range(1, limite + 1):
        distrito = f"{numero:02d} {municipio}"
        filas_distritos.append((municipio, distrito, numero))

df_catalogo_distritos = spark.createDataFrame(
    filas_distritos, "municipio string, distrito_texto string, numero_distrito int"
)
print("Distritos ordinarios en el catálogo:", len(filas_distritos))
df_catalogo_distritos.orderBy("municipio", "numero_distrito").show(5, truncate=False)

# COMMAND ----------

# MAGIC %md
# MAGIC Construye el catálogo de distritos por borough y muestra sus primeras filas.

# COMMAND ----------

def normalizar_texto(columna):
    """Unifica espacios y mayúsculas. Un texto vacío se convierte en nulo."""
    limpio = F.trim(F.regexp_replace(F.col(columna), r"\s+", " "))
    return F.when(F.length(limpio) > 0, F.upper(limpio))

def tipar_solicitudes(df):
    """Añade columnas tipadas y estandarizadas a un DataFrame de Bronze."""
    return df.select(
        "*",
        F.trim("unique_key").alias("clave"),
        F.expr("try_cast(created_date AS TIMESTAMP)").alias("fecha_creacion"),
        F.expr("try_cast(closed_date AS TIMESTAMP)").alias("cierre_leido"),
        F.expr("try_cast(latitude AS DOUBLE)").alias("lat"),
        F.expr("try_cast(longitude AS DOUBLE)").alias("lon"),
        normalizar_texto("borough").alias("municipio"),
        normalizar_texto("community_board").alias("distrito_texto"),
        normalizar_texto("complaint_type").alias("categoria"),
        F.coalesce(normalizar_texto("descriptor"), F.lit("SIN DETALLE")).alias("motivo"),
        F.coalesce(normalizar_texto("status"), F.lit("SIN ESTADO")).alias("estado"),
        F.coalesce(normalizar_texto("agency"), F.lit("SIN AGENCIA")).alias("agencia"),
    )

# COMMAND ----------

# MAGIC %md
# MAGIC Define cómo normalizar textos y convertir fechas y coordenadas para su revisión.

# COMMAND ----------

def marcar_calidad(df_tipado, catalogo_distritos):
    """Añade banderas de diagnóstico sin eliminar solicitudes."""
    df = df_tipado.join(catalogo_distritos, ["municipio", "distrito_texto"], "left")
    dentro_de_nyc = (
        F.col("lat").between(40.49, 40.92) & F.col("lon").between(-74.26, -73.70)
    )
    cierre_anterior = F.col("cierre_leido") < F.col("fecha_creacion")
    mismo_texto = (
        F.col("categoria").eqNullSafe(F.col("complaint_type"))
        & F.col("motivo").eqNullSafe(F.col("descriptor"))
    )
    return df.select(
        "*",
        F.coalesce(F.length("clave") > 0, F.lit(False)).alias("clave_ok"),
        F.coalesce(F.year("fecha_creacion") == 2025, F.lit(False)).alias("fecha_ok"),
        (normalizar_texto("closed_date").isNotNull() &
         (F.col("cierre_leido").isNull() | cierre_anterior)).alias("cierre_invalido"),
        F.coalesce(F.col("municipio").isin(list(LIMITES_DISTRITO)), F.lit(False)).alias("borough_ok"),
        F.col("numero_distrito").isNotNull().alias("distrito_ok"),
        F.coalesce(dentro_de_nyc, F.lit(False)).alias("coordenadas_ok"),
        (~mismo_texto).alias("texto_modificado"),
    )

df_revision_banquetas = marcar_calidad(tipar_solicitudes(df_banquetas), df_catalogo_distritos)
df_revision_obstrucciones = marcar_calidad(tipar_solicitudes(df_obstrucciones), df_catalogo_distritos)

# COMMAND ----------

# MAGIC %md
# MAGIC Cruza cada fuente con el catálogo de distritos y añade indicadores de calidad para claves, fechas, ubicación y texto.

# COMMAND ----------

def contar_si(condicion):
    """Cuenta las filas que cumplen una condición de Spark."""
    return F.count(F.when(condicion, 1))

fuentes_revision = {
    "banquetas": df_revision_banquetas,
    "obstrucciones": df_revision_obstrucciones,
}
for fuente, df_revision in fuentes_revision.items():
    print(TIPOS[fuente], "| columnas originales:", len(bronze[fuente].columns))
    df_revision.select(
        F.count("*").alias("filas"),
        contar_si(~F.col("clave_ok")).alias("sin_clave"),
        (contar_si(F.col("clave_ok")) - F.countDistinct(F.when(F.col("clave_ok"), F.col("clave")))).alias("copias_adicionales"),
        contar_si(~F.col("fecha_ok")).alias("altas_invalidas"),
        contar_si(F.col("cierre_invalido")).alias("cierres_invalidos"),
        contar_si(~F.col("borough_ok")).alias("borough_invalido"),
        contar_si(~F.col("distrito_ok")).alias("distrito_invalido"),
        contar_si(~F.col("coordenadas_ok")).alias("coordenadas_invalidas"),
    ).show()
    df_repetidas = df_revision.filter("clave_ok").groupBy("clave").count().filter("count > 1")
    display(df_repetidas.orderBy(F.desc("count"), "clave").limit(5))

# COMMAND ----------

# MAGIC %md
# MAGIC Cuenta registros, claves repetidas e inconsistencias y muestra ejemplos de claves duplicadas por fuente.

# COMMAND ----------

perfiles = []
for fuente, df in bronze.items():
    expresiones = [contar_si(normalizar_texto(campo).isNull()).alias(campo) for campo in CAMPOS]
    vacios = df.agg(*expresiones).first()
    for campo, tipo in df.dtypes:
        perfiles.append((TIPOS[fuente], campo, tipo, vacios[campo]))

df_nulos = spark.createDataFrame(
    perfiles, "tipo_reporte string, columna string, tipo_bronze string, nulos_o_blancos long"
)
display(df_nulos.orderBy("tipo_reporte", F.desc("nulos_o_blancos"), "columna"))

# COMMAND ----------

# MAGIC %md
# MAGIC Cuenta nulos y textos vacíos de cada campo y muestra su tipo en Bronze.

# COMMAND ----------

# Límites de referencia y definición del intervalo intercuartílico.
FACTOR_IQR = 1.5
print("Distritos ordinarios por borough:", LIMITES_DISTRITO)
print("IQR = Q3 - Q1 | Factor de las cercas:", FACTOR_IQR)

# COMMAND ----------

# MAGIC %md
# MAGIC Establece el factor de 1.5 para calcular los límites del rango intercuartílico y muestra las referencias geográficas.

# COMMAND ----------

def depurar_solicitudes(df_revision):
    """Filtra altas válidas y conserva una copia determinista por clave dentro de la fuente."""
    df_validas = (
        df_revision.filter("clave_ok AND fecha_ok")
        .withColumn("fecha_cierre", F.when(~F.col("cierre_invalido"), F.col("cierre_leido")))
        .withColumn("huella", F.sha2(F.to_json(F.struct(*CAMPOS)), 256))
    )
    prioridad = Window.partitionBy("clave").orderBy(F.desc_nulls_last("fecha_cierre"), "huella")
    segundos = F.col("fecha_cierre").cast("long") - F.col("fecha_creacion").cast("long")
    return (
        df_validas.withColumn("orden", F.row_number().over(prioridad))
        .filter("orden = 1")
        .drop("orden")
        .withColumn("dias_resolucion", F.when(F.col("estado") == "CLOSED", segundos / 86400.0))
    )

df_unicas_banquetas = depurar_solicitudes(df_revision_banquetas)
df_unicas_obstrucciones = depurar_solicitudes(df_revision_obstrucciones)

# COMMAND ----------

# MAGIC %md
# MAGIC Conserva altas válidas de 2025, elige una fila por clave dentro de cada fuente y calcula los días de resolución evaluables.

# COMMAND ----------

def seleccionar_columnas_limpias(df, tipo_reporte):
    """Proyecta los campos de análisis y conserva las banderas y la procedencia."""
    return df.select(
        F.col("clave").alias("unique_key"),
        "fecha_creacion", "fecha_cierre", "agencia", "categoria", "motivo",
        normalizar_texto("location_type").alias("tipo_ubicacion"),
        F.trim("incident_zip").alias("codigo_postal"),
        F.when(F.col("borough_ok"), F.col("municipio")).otherwise(SIN_BOROUGH).alias("borough"),
        F.when(F.col("distrito_ok"), F.col("distrito_texto")).alias("community_board"),
        F.when(F.col("coordenadas_ok"), F.col("lat")).alias("latitud"),
        F.when(F.col("coordenadas_ok"), F.col("lon")).alias("longitud"),
        "estado", "resolution_description", "dias_resolucion", "cierre_invalido",
        "borough_ok", "distrito_ok", "coordenadas_ok", "huella",
        F.lit(tipo_reporte).alias("tipo_reporte"),
    )

df_banquetas_limpias = seleccionar_columnas_limpias(df_unicas_banquetas, TIPOS["banquetas"])
df_obstrucciones_limpias = seleccionar_columnas_limpias(df_unicas_obstrucciones, TIPOS["obstrucciones"])
display(df_banquetas_limpias.select("unique_key", "fecha_creacion", "borough", "community_board", "motivo")
        .orderBy("unique_key").limit(5))

# COMMAND ----------

# MAGIC %md
# MAGIC Selecciona las columnas de salida, ajusta los valores geográficos inválidos y etiqueta las dos fuentes.

# COMMAND ----------

def auditar_fuente(df_revision, df_unicas, tipo):
    """Devuelve filas de auditoría con regla, población anterior, afectados y población final."""
    inicio = df_revision.agg(
        F.count("*").alias("filas"),
        contar_si(F.col("clave_ok")).alias("con_clave"),
        contar_si(F.col("clave_ok") & F.col("fecha_ok")).alias("en_periodo"),
    ).first()
    controles = {
        "Anular cierre inválido": F.col("cierre_invalido"),
        "Cierre de origen ausente": normalizar_texto("closed_date").isNull(),
        "Asignar borough desconocido": ~F.col("borough_ok"),
        "Marcar distrito sin asignación válida": ~F.col("distrito_ok"),
        "Anular pareja de coordenadas": ~F.col("coordenadas_ok"),
        "Normalizar categoría o motivo": F.col("texto_modificado"),
        "Calcular duración evaluable": F.col("dias_resolucion").isNotNull(),
    }
    medidas = [contar_si(condicion).alias(regla) for regla, condicion in controles.items()]
    fin = df_unicas.agg(F.count("*").alias("filas"), *medidas).first()
    filas = [
        (tipo, "Excluir clave vacía", inicio.filas, inicio.filas - inicio.con_clave, inicio.con_clave),
        (tipo, "Excluir alta inválida/fuera de 2025", inicio.con_clave, inicio.con_clave - inicio.en_periodo, inicio.en_periodo),
        (tipo, "Quitar copias dentro de la fuente", inicio.en_periodo, inicio.en_periodo - fin.filas, fin.filas),
    ]
    for regla in controles:
        filas.append((tipo, regla, fin.filas, fin[regla], fin.filas))
    return filas

# COMMAND ----------

# MAGIC %md
# MAGIC Define cómo contar las filas antes y después de cada regla y registrar los campos afectados.

# COMMAND ----------

def tabla_auditoria(filas):
    esquema = "paso int, fuente string, regla string, antes long, afectados long, despues long"
    numeradas = [(paso, *fila) for paso, fila in enumerate(filas, start=1)]
    return spark.createDataFrame(numeradas, esquema).orderBy("paso")

auditoria_fuentes = (
    auditar_fuente(df_revision_banquetas, df_unicas_banquetas, TIPOS["banquetas"])
    + auditar_fuente(df_revision_obstrucciones, df_unicas_obstrucciones, TIPOS["obstrucciones"])
)
display(tabla_auditoria(auditoria_fuentes))

# COMMAND ----------

# MAGIC %md
# MAGIC Reúne y muestra la auditoría de limpieza de las dos fuentes.

# COMMAND ----------

unidas = df_banquetas_limpias.unionByName(df_obstrucciones_limpias)
prioridad_global = Window.partitionBy("unique_key").orderBy(F.desc_nulls_last("fecha_cierre"), "huella", "tipo_reporte")
unicas = unidas.withColumn("orden", F.row_number().over(prioridad_global)).where("orden = 1").drop("orden", "huella")

# COMMAND ----------

# MAGIC %md
# MAGIC Une las fuentes por nombre de columna y conserva una sola fila por clave en el conjunto completo.

# COMMAND ----------

# Los percentiles se calculan con precisión relativa aproximada de 1/10000.
cuartiles = unicas.groupBy("tipo_reporte").agg(F.percentile_approx("dias_resolucion", [0.25, 0.75], 10000).alias("q"))
cuartiles = cuartiles.select("tipo_reporte", F.col("q")[0].alias("q1"), F.col("q")[1].alias("q3"))
cuartiles = (cuartiles.withColumn("iqr", F.col("q3") - F.col("q1"))
             .withColumn("limite_inferior", F.col("q1") - FACTOR_IQR * F.col("iqr"))
             .withColumn("limite_superior", F.col("q3") + FACTOR_IQR * F.col("iqr")))

# COMMAND ----------

# MAGIC %md
# MAGIC Calcula los cuartiles y los límites del rango intercuartílico para los tiempos de resolución de cada tipo de reporte.

# COMMAND ----------

integrada = (unicas.join(cuartiles, "tipo_reporte")
             .withColumn("resolucion_atipica", ~F.col("dias_resolucion").between(F.col("limite_inferior"), F.col("limite_superior")))
             .withColumn("mes", F.trunc("fecha_creacion", "month"))
             .withColumn("id_captura", F.lit(manifiesto["captura"])))
silver = guardar_delta(integrada, "silver", "solicitudes")

# COMMAND ----------

# MAGIC %md
# MAGIC Marca duraciones atípicas, añade el mes y el identificador de captura y guarda Silver en Delta.

# COMMAND ----------

total_antes = sum(despues for _, regla, _, _, despues in auditoria_fuentes
                  if regla == "Quitar copias dentro de la fuente")
resumen_claves = silver.agg(F.count("*").alias("filas"), F.countDistinct("unique_key").alias("claves")).first()
total_silver = resumen_claves.filas
assert total_silver == resumen_claves.claves and total_silver > 0, "Revisar la unicidad o una cohorte vacía."

auditoria_integracion = [
    ("Ambas", "Quitar claves coincidentes entre fuentes", total_antes, total_antes - total_silver, total_silver)
]
df_atipicos = silver.groupBy("tipo_reporte").agg(
    F.count("*").alias("filas"), contar_si(F.col("resolucion_atipica")).alias("atipicos")
)
for fila in df_atipicos.orderBy("tipo_reporte").collect():
    auditoria_integracion.append((fila.tipo_reporte, "Marcar duraciones atípicas", fila.filas, fila.atipicos, fila.filas))

df_auditoria = tabla_auditoria(auditoria_fuentes + auditoria_integracion)
display(silver.select("tipo_reporte", "q1", "q3", "iqr", "limite_inferior", "limite_superior").distinct().orderBy("tipo_reporte"))
display(df_auditoria)

# COMMAND ----------

# MAGIC %md
# MAGIC Verifica la unicidad de las claves y añade a la auditoría el balance de integración y los valores atípicos.

# COMMAND ----------

# Dimensiones pequeñas para representar explícitamente meses sin reportes.
silver.createOrReplaceTempView("solicitudes_peaton311")
meses = spark.sql("SELECT explode(sequence(DATE '2025-01-01', DATE '2025-12-01', INTERVAL 1 MONTH)) AS mes")
tipos = spark.createDataFrame([(t,) for t in TIPOS.values()], "tipo_reporte string")
ambitos = spark.createDataFrame([(b,) for b in ["CIUDAD", *LIMITES_DISTRITO, SIN_BOROUGH]], "ambito_borough string")
por_ambito = silver.withColumn("ambito_borough", F.explode(F.array(F.lit("CIUDAD"), F.col("borough"))))

# COMMAND ----------

# MAGIC %md
# MAGIC Registra Silver como vista temporal y arma el calendario completo, los tipos de reporte y los ámbitos disponibles.

# COMMAND ----------

def agregar_periodos(df):
    """Genera las dos agrupaciones que puede elegir el usuario en Tableau."""
    periodos = F.array(F.lit("ANUAL"), F.date_format("mes", "yyyy-MM"))
    return df.withColumn("periodo", F.explode(periodos))

def porcentaje(parte, total):
    """Calcula un porcentaje con dos decimales cuando hay una base de comparación."""
    return F.when(total > 0, F.round(F.lit(100).cast("decimal(4,1)") * parte / total, 2))
print("Filtros de periodo para las tablas con cortes:", "ANUAL o 2025-01 hasta 2025-12")

# COMMAND ----------

# MAGIC %md
# MAGIC Define las funciones que generan los cortes mensual y anual y calculan porcentajes con denominador mayor que cero.

# COMMAND ----------

conteo_mes = por_ambito.groupBy("ambito_borough", "mes", "tipo_reporte").count().withColumnRenamed("count", "reportes")
grilla = ambitos.crossJoin(meses).crossJoin(tipos)
anterior = Window.partitionBy("ambito_borough", "tipo_reporte").orderBy("mes")
df_mensual = (grilla.join(conteo_mes, ["ambito_borough", "mes", "tipo_reporte"], "left").fillna(0, ["reportes"])
      .withColumn("reportes_mes_previo", F.lag("reportes").over(anterior))
      .withColumn("cambio_reportes", F.col("reportes") - F.col("reportes_mes_previo"))
      .withColumn("variacion_pct", porcentaje(F.col("cambio_reportes"), F.col("reportes_mes_previo"))))

# COMMAND ----------

# MAGIC %md
# MAGIC Calcula en PySpark los reportes mensuales y el cambio frente al mes anterior por ámbito y tipo.

# COMMAND ----------

sql_mensual = spark.sql("""
WITH calendario AS (
    SELECT explode(sequence(DATE '2025-01-01', DATE '2025-12-01', INTERVAL 1 MONTH)) AS mes
),
familias(tipo_reporte) AS (VALUES ('Banqueta'), ('Obstrucción')),
conteo AS (
    SELECT mes, tipo_reporte, COUNT(*) AS reportes
    FROM solicitudes_peaton311
    GROUP BY mes, tipo_reporte
),
serie AS (
    SELECT c.mes, f.tipo_reporte, COALESCE(t.reportes, 0) AS reportes
    FROM calendario c CROSS JOIN familias f
    LEFT JOIN conteo t ON c.mes = t.mes AND f.tipo_reporte = t.tipo_reporte
),
comparacion AS (
    SELECT *, LAG(reportes) OVER (PARTITION BY tipo_reporte ORDER BY mes) AS reportes_mes_previo
    FROM serie
)
SELECT *, reportes - reportes_mes_previo AS cambio_reportes,
       CASE WHEN reportes_mes_previo > 0
            THEN ROUND(100.0 * (reportes - reportes_mes_previo) / reportes_mes_previo, 2)
       END AS variacion_pct
FROM comparacion
""")
display(sql_mensual.orderBy("mes", "tipo_reporte"))

# COMMAND ----------

# MAGIC %md
# MAGIC Calcula y muestra en Spark SQL la serie mensual de toda la ciudad por tipo.

# COMMAND ----------

distritos = agregar_periodos(silver.where("distrito_ok")).withColumn(
    "tipo_seleccion", F.explode(F.array(F.lit("AMBOS"), F.col("tipo_reporte"))))
claves_v2 = ["periodo", "borough", "tipo_seleccion"]
particion_v2 = Window.partitionBy(*claves_v2)
df_distritos = (distritos.groupBy(*claves_v2, "community_board").agg(F.count("*").alias("reportes"))
      .withColumn("total_asignable_borough", F.sum("reportes").over(particion_v2))
      .withColumn("puesto_borough", F.dense_rank().over(particion_v2.orderBy(F.desc("reportes"))))
      .withColumn("pct_asignable", porcentaje(F.col("reportes"), F.col("total_asignable_borough"))))

# COMMAND ----------

# MAGIC %md
# MAGIC Calcula en PySpark el volumen, el puesto y la cuota de cada distrito dentro de su borough.

# COMMAND ----------

sql_distritos = spark.sql("""
WITH conteo AS (
    SELECT borough, community_board, COUNT(*) AS reportes
    FROM solicitudes_peaton311
    WHERE distrito_ok
    GROUP BY borough, community_board
),
distritos AS (
    SELECT *,
           SUM(reportes) OVER (PARTITION BY borough) AS total_asignable_borough,
           DENSE_RANK() OVER (PARTITION BY borough ORDER BY reportes DESC) AS puesto_borough
    FROM conteo
)
SELECT *, ROUND(100.0 * reportes / total_asignable_borough, 2) AS pct_asignable
FROM distritos
""")
display(sql_distritos.orderBy("borough", "puesto_borough", "community_board"))

# COMMAND ----------

# MAGIC %md
# MAGIC Calcula y muestra en Spark SQL los distritos válidos, sus totales anuales y su posición dentro de cada borough.

# COMMAND ----------

claves_v3 = ["periodo", "ambito_borough", "tipo_reporte"]
particion_v3 = Window.partitionBy(*claves_v3)
df_motivos = (agregar_periodos(por_ambito).groupBy(*claves_v3, "motivo").agg(F.count("*").alias("reportes"))
      .withColumn("total_tipo", F.sum("reportes").over(particion_v3))
      .withColumn("pct_tipo", porcentaje(F.col("reportes"), F.col("total_tipo")))
      .withColumn("puesto_motivo", F.row_number().over(particion_v3.orderBy(F.desc("reportes"), "motivo")))
      .where("puesto_motivo <= 10"))

# COMMAND ----------

# MAGIC %md
# MAGIC Calcula en PySpark los diez motivos principales por corte y tipo y su porcentaje sobre todos los motivos de ese grupo.

# COMMAND ----------

sql_motivos = spark.sql("""
WITH conteo AS (
    SELECT tipo_reporte, motivo, COUNT(*) AS reportes
    FROM solicitudes_peaton311
    GROUP BY tipo_reporte, motivo
),
motivos AS (
    SELECT *,
           SUM(reportes) OVER (PARTITION BY tipo_reporte) AS total_tipo,
           ROW_NUMBER() OVER (PARTITION BY tipo_reporte ORDER BY reportes DESC, motivo) AS puesto_motivo
    FROM conteo
)
SELECT *, ROUND(100.0 * reportes / total_tipo, 2) AS pct_tipo
FROM motivos
WHERE puesto_motivo <= 10
""")
display(sql_motivos.orderBy("tipo_reporte", "puesto_motivo"))

# COMMAND ----------

# MAGIC %md
# MAGIC Calcula y muestra en Spark SQL los motivos más frecuentes de cada tipo para toda la ciudad en 2025.

# COMMAND ----------

por_territorio = df_mensual.where("ambito_borough <> 'CIUDAD'").select(
    F.col("ambito_borough").alias("borough"), "mes", "tipo_reporte", "reportes")
particion_v4 = Window.partitionBy("periodo", "borough")
df_comparacion = (agregar_periodos(por_territorio).groupBy("periodo", "borough", "tipo_reporte")
      .agg(F.sum("reportes").alias("reportes"))
      .withColumn("total_borough", F.sum("reportes").over(particion_v4))
      .withColumn("pct_borough", porcentaje(F.col("reportes"), F.col("total_borough"))))

# COMMAND ----------

# MAGIC %md
# MAGIC Calcula en PySpark el volumen de cada tipo y su porcentaje sobre el total del borough.

# COMMAND ----------

sql_comparacion = spark.sql("""
WITH territorios(borough) AS (
    VALUES ('BRONX'), ('BROOKLYN'), ('MANHATTAN'), ('QUEENS'), ('STATEN ISLAND'), ('SIN ASIGNAR')
),
familias(tipo_reporte) AS (VALUES ('Banqueta'), ('Obstrucción')),
conteo AS (
    SELECT borough, tipo_reporte, COUNT(*) AS reportes
    FROM solicitudes_peaton311
    GROUP BY borough, tipo_reporte
),
serie AS (
    SELECT b.borough, f.tipo_reporte, COALESCE(c.reportes, 0) AS reportes
    FROM territorios b CROSS JOIN familias f
    LEFT JOIN conteo c ON b.borough = c.borough AND f.tipo_reporte = c.tipo_reporte
),
totales AS (
    SELECT *, SUM(reportes) OVER (PARTITION BY borough) AS total_borough
    FROM serie
)
SELECT *, CASE WHEN total_borough > 0 THEN ROUND(100.0 * reportes / total_borough, 2) END AS pct_borough
FROM totales
""")
display(sql_comparacion.orderBy("borough", "tipo_reporte"))

# COMMAND ----------

# MAGIC %md
# MAGIC Calcula y muestra en Spark SQL la composición anual de cada borough por tipo de reporte.

# COMMAND ----------

indicadores = (silver.groupBy("tipo_reporte").agg(
    F.count("*").alias("solicitudes"), contar_si(F.col("estado") == "CLOSED").alias("cerrados"),
    F.count("dias_resolucion").alias("cierres_con_duracion"), F.round(F.avg("dias_resolucion"), 2).alias("media_dias"),
    F.round(F.percentile_approx("dias_resolucion", 0.5, 10000), 2).alias("mediana_dias"),
    contar_si(F.col("resolucion_atipica")).alias("duraciones_atipicas"), contar_si(F.col("distrito_ok")).alias("con_distrito"),
    contar_si(F.col("borough_ok")).alias("con_borough"), contar_si(F.col("coordenadas_ok")).alias("con_coordenadas"))
    .withColumn("pct_cerrados", porcentaje(F.col("cerrados"), F.col("solicitudes")))
    .withColumn("pct_con_distrito", porcentaje(F.col("con_distrito"), F.col("solicitudes"))))
display(indicadores.orderBy("tipo_reporte"))

# COMMAND ----------

# MAGIC %md
# MAGIC Resume por tipo el volumen, el porcentaje de cierres, la duración, los atípicos y la cobertura geográfica.

# COMMAND ----------

agencias = spark.sql("""
    WITH x AS (SELECT tipo_reporte,agencia,count(*) AS reportes FROM solicitudes_peaton311 GROUP BY tipo_reporte,agencia)
    SELECT *,dense_rank() OVER(PARTITION BY tipo_reporte ORDER BY reportes DESC) AS puesto,
           round(100.0*reportes/sum(reportes) OVER(PARTITION BY tipo_reporte),2) AS pct_tipo FROM x
""")
display(agencias.orderBy("tipo_reporte", "puesto", "agencia"))

# COMMAND ----------

# MAGIC %md
# MAGIC Agrupa las solicitudes por agencia y calcula su posición por volumen dentro de cada tipo.

# COMMAND ----------

import csv
salida = volumen / "exportaciones" / manifiesto["captura"] / uuid.uuid4().hex
salida.mkdir(parents=True, exist_ok=False)
definiciones = [
    ("01_mensual", df_mensual, ["ambito_borough", "mes", "tipo_reporte"]),
    ("02_distritos", df_distritos, ["periodo", "borough", "tipo_seleccion", "community_board"]),
    ("03_motivos", df_motivos, ["periodo", "ambito_borough", "tipo_reporte", "puesto_motivo"]),
    ("04_comparacion", df_comparacion, ["periodo", "borough", "tipo_reporte"])] 

print("Carpeta de esta ejecución:", salida)

# COMMAND ----------

# MAGIC %md
# MAGIC Crea la carpeta de exportación y define las cuatro tablas que se entregarán a Tableau.

# COMMAND ----------

gold, exportados = {}, {}
for nombre, agregado, orden in definiciones:
    df = guardar_delta(agregado, "gold", nombre)
    gold[nombre] = df
    destino = salida / f"{nombre}.csv"
    with destino.open("w", encoding="utf-8", newline="") as archivo:
        escritor = csv.writer(archivo, lineterminator="\n")
        escritor.writerow(df.columns)
        n = 0
        for fila in df.orderBy(*orden).toLocalIterator():
            escritor.writerow(tuple(fila))
            n += 1
    exportados[nombre] = n
    print(nombre, "| filas exportadas:", n, "| tamaño en bytes:", destino.stat().st_size)
print("Carpeta de esta ejecución:", salida)

# COMMAND ----------

# MAGIC %md
# MAGIC Guarda las tablas Gold en Delta y escribe un CSV por gráfica en el Volume.

# COMMAND ----------

ejemplo = silver.select("unique_key", "tipo_reporte", "id_captura", "borough", "motivo").orderBy("unique_key").first()
origen = next(k for k, tipo in TIPOS.items() if tipo == ejemplo.tipo_reporte)
print("Ejemplo en Silver:", ejemplo.asDict())
print("Tabla Bronze:", tabla("bronze", origen), "| Manifiesto:", ruta_cruda / "manifiesto.json")
display(bronze[origen].where(F.trim("unique_key") == ejemplo.unique_key).select(
    "unique_key", "complaint_type", "descriptor", "borough", "community_board", "created_date", "closed_date"))
for nombre in gold:
    print(nombre + ".csv", "←", tabla("gold", nombre), "←", tabla("silver", "solicitudes"))

# COMMAND ----------

# MAGIC %md
# MAGIC Toma una clave de Silver y recupera los datos originales de la misma solicitud en Bronze.

# COMMAND ----------

def comparar_resultados(izquierda, derecha, etiqueta):
    # exceptAll conserva multiplicidades. Se alinean el orden de columnas y sus tipos.
    campos = izquierda.schema.fields
    columnas = [F.col(campo.name).cast(campo.dataType).alias(campo.name) for campo in campos]
    filas_comparables = derecha.select(*columnas)
    faltantes = izquierda.exceptAll(filas_comparables)
    sobrantes = filas_comparables.exceptAll(izquierda)
    if faltantes.limit(1).count() or sobrantes.limit(1).count():
        raise AssertionError(f"Hay diferencias en {etiqueta}.")
    print("OK |", etiqueta)

# COMMAND ----------

# MAGIC %md
# MAGIC Define cómo comparar dos tablas y detectar filas faltantes o sobrantes, incluidas las repeticiones.

# COMMAND ----------

for nombre, _, clave in definiciones:
    df = gold[nombre]
    n_filas = df.count()
    assert n_filas == exportados[nombre] == df.select(*clave).distinct().count(), f"Clave Gold o exportación: {nombre}"
    leido = (spark.read.schema(df.schema).option("header", True).option("mode", "FAILFAST")
             .option("multiLine", True).option("escape", '"').csv(str(salida / f"{nombre}.csv")))
    comparar_resultados(df, leido, f"Gold y CSV completos: {nombre}")

# COMMAND ----------

# MAGIC %md
# MAGIC Vuelve a leer cada CSV y comprueba su contenido y sus claves contra Gold.

# COMMAND ----------

comparaciones = [
    ("01_mensual", "ambito_borough = 'CIUDAD'", sql_mensual),
    ("02_distritos", "periodo = 'ANUAL' AND tipo_seleccion = 'AMBOS'", sql_distritos),
    ("03_motivos", "periodo = 'ANUAL' AND ambito_borough = 'CIUDAD'", sql_motivos),
    ("04_comparacion", "periodo = 'ANUAL'", sql_comparacion)]
for nombre, condicion, consulta in comparaciones:
    vista = gold[nombre].where(condicion).select(*consulta.columns)
    comparar_resultados(vista, consulta, f"PySpark y SQL: {nombre}")

# COMMAND ----------

# MAGIC %md
# MAGIC Compara las cuatro consultas SQL con los cortes equivalentes de las tablas calculadas con PySpark.

# COMMAND ----------

def sumar(df, campo="reportes"):
    return df.agg(F.coalesce(F.sum(campo), F.lit(0)).alias("n")).first().n
assert sumar(sql_mensual) == total_silver == sumar(sql_comparacion), "Revisar totales de ciudad y borough."
assert sumar(sql_distritos) == silver.where("distrito_ok").count(), "Revisar la cobertura distrital."
assert sumar(sql_motivos.select("tipo_reporte", "total_tipo").distinct(), "total_tipo") == total_silver, "Revisar denominador de motivos."
assert sql_mensual.count() == 12 * len(TIPOS), "El calendario de ciudad debe incluir las dos familias cada mes."
(salida / "LISTO.txt").write_text(f"Captura {manifiesto['captura']} verificada. Cuatro CSV conciliados.", encoding="utf-8")
print("Controles superados. Exportación verificada:", salida)

# COMMAND ----------

# MAGIC %md
# MAGIC Concilia los totales de las gráficas con Silver y crea el archivo LISTO al superar las comprobaciones.

# COMMAND ----------

def registros(df):
    # Solo se recogen resúmenes pequeños, nunca la tabla individual Silver.
    return [r.asDict(recursive=True) for r in df.collect()]

# Incluye a todos los distritos empatados en los tres primeros niveles de volumen de la ciudad.
orden_ciudad = Window.orderBy(F.desc("reportes"))
destacados = sql_distritos.withColumn("nivel_volumen_ciudad", F.dense_rank().over(orden_ciudad)).where("nivel_volumen_ciudad <= 3")

# COMMAND ----------

# MAGIC %md
# MAGIC Selecciona los distritos de mayor volumen y define cómo recuperar los resúmenes de Spark.

# COMMAND ----------

resumen_defensa = {
    "captura": manifiesto["captura"], "extraido_hasta_utc": manifiesto["fin_utc"], "integrantes": INTEGRANTES,
    "universo": "Solicitudes creadas durante 2025 en NYC, estado observado en la extracción.",
    "categorias": [dict(categoria=n, universo_2025=u, decision=d, admitidos=a) for n,u,d,a,_ in seleccion],
    "filas_bronze": {TIPOS[k]: v["total"] for k,v in manifiesto["fuentes"].items()}, "solicitudes_silver": total_silver,
    "v1_meses_ciudad": registros(sql_mensual.orderBy("tipo_reporte", "mes")),
    "v2_distritos_destacados": registros(destacados.orderBy("nivel_volumen_ciudad", "borough", "community_board")),
    "v3_tres_motivos_por_tipo": registros(sql_motivos.where("puesto_motivo <= 3").orderBy("tipo_reporte", "puesto_motivo")),
    "v4_composicion_anual": registros(sql_comparacion.orderBy("borough", "tipo_reporte")),
    "gestion_y_cobertura": registros(indicadores.orderBy("tipo_reporte")),
    "agencias_primer_puesto": registros(agencias.where("puesto = 1").orderBy("tipo_reporte", "agencia")),
    "umbrales_dias": registros(silver.select("tipo_reporte","q1","q3","limite_inferior","limite_superior").distinct().orderBy("tipo_reporte")),
    "auditoria": registros(df_auditoria), "csv_verificados": exportados}

# COMMAND ----------

# MAGIC %md
# MAGIC Reúne los resultados de las cuatro gráficas, los indicadores y la auditoría en un resumen.

# COMMAND ----------

def formato_json(objeto):
    from decimal import Decimal
    if isinstance(objeto, Decimal):
        return float(objeto)
    return str(objeto)
contenido = json.dumps(resumen_defensa, ensure_ascii=False, default=formato_json)
archivo_resumen = salida / "resultados_para_compartir.json"
archivo_resumen.write_text(contenido, encoding="utf-8")
# Frases descriptivas para comprobar a simple vista los denominadores antes de compartir los resultados.
print("Lectura del corte", manifiesto["fin_utc"], "| Solicitudes únicas:", total_silver)
for gestion in resumen_defensa["gestion_y_cobertura"]:
    tipo = gestion["tipo_reporte"]
    serie = [fila for fila in resumen_defensa["v1_meses_ciudad"] if fila["tipo_reporte"] == tipo]
    pico = max(fila["reportes"] for fila in serie)
    meses_pico = ", ".join(str(fila["mes"])[:7] for fila in serie if fila["reportes"] == pico)
    print(f"{tipo}: el mayor volumen mensual fue de {pico} reportes, en {meses_pico}.")
    lider = next(f for f in resumen_defensa["v3_tres_motivos_por_tipo"] if f["tipo_reporte"] == tipo and f["puesto_motivo"] == 1)
    print(f"El primer motivo según el orden documentado fue {lider['motivo']}: {lider['reportes']} de "
          f"{lider['total_tipo']} reportes ({lider['pct_tipo']} %).")
    print(f"Se pudo asignar distrito a {gestion['con_distrito']} de {gestion['solicitudes']} solicitudes de esta familia.")
print("También puedes adjuntar este archivo:", archivo_resumen)
print("INICIO_RESULTADOS_311")
print(contenido)
print("FIN_RESULTADOS_311")

# COMMAND ----------

# MAGIC %md
# MAGIC Escribe el JSON de resultados, imprime cifras para revisión y muestra el bloque que se puede compartir.
