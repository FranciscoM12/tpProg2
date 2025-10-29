# smn_data_parallel.R
# Procesamiento paralelo de muchos archivos .txt en Windows
# Usa tidyverse + furrr + vroom + stringi + data.table
# ------------------------------------------------

options(scipen=999)
rm(list = ls())

# Carga de las librerías necesarias
library(rstudioapi)
library(tidyverse)
library(furrr)
library(vroom)
library(stringi)
library(data.table)
library(lubridate)

setwd(file.path(dirname(rstudioapi::getSourceEditorContext()$path), ""))

ruta_base <- paste0(getwd(), "/data/")

# ---------- Parámetros (ajustá según tu máquina) ----------
dir_origen <- paste0(ruta_base, "smn-data-day")
dir_estaciones <- paste0(ruta_base, "smn-estaciones/smn_estaciones.csv")
dir_precipitaciones <- paste0(ruta_base, "smn-precipitaciones/smn_precipitaciones.txt")
archivo_salida_final <- "datos_meteorologicos_completos.csv"

# Número de workers: por defecto detecta núcleos y reserva 1 libre (no sobrecargar)
available_cores <- future::availableCores()
nworkers <- max(1, available_cores - 1)
message("Cores disponibles: ", available_cores, " -> usando workers = ", nworkers)

# Valores que queremos tratar como NA en la lectura
na_values <- c("S/D", "NA", "null", "")

# ---------- Helpers ----------
# Procesa un vector de archivos (un "chunk" que correrá en un worker)
process_files_chunk <- function(files_vec) {
  out_list <- vector("list", length(files_vec))
  idx <- 1L
  
  for (f in files_vec) {
    # lectura rápida de líneas con encoding Latin1
    lines <- readr::read_lines(f, locale = locale(encoding = "Latin1"))
    if (length(lines) <= 2) {
      next
    }
    
    # saltar las dos primeras líneas (cabeceras)
    lines <- lines[-c(1,2)]
    # reemplazar 2+ espacios por coma (vectorizado y rápido)
    lines <- stringi::stri_replace_all_regex(lines, "\\s{2,}", ",")
    
    # Reconstrucción de líneas cortadas (vectorizado):
    # contamos comas por línea; si una línea tiene <7 comas (menos de 8 columnas),
    # la concatenamos al siguiente.
    if (length(lines) > 0) {
      comma_counts <- stringi::stri_count_regex(lines, ",")
      # iteramos index (esto es lineal y rápido, no hacemos split por columnas)
      i <- 1L
      while (i < length(lines)) {
        if (comma_counts[i] < 7) {
          # concatenar al siguiente
          lines[i + 1] <- paste0(lines[i], lines[i + 1])
          comma_counts[i + 1] <- comma_counts[i + 1] + comma_counts[i]
          lines[i] <- NA_character_  # marcar para eliminar luego
        }
        i <- i + 1L
      }
      # si la ultima línea quedó con menos de 7 comas, la tiramos (incompleta)
      if (comma_counts[length(lines)] < 7) {
        lines[length(lines)] <- NA_character_
      }
      
      lines_clean <- lines[!is.na(lines)]
    } else {
      lines_clean <- character(0)
    }
    
    if (length(lines_clean) == 0) {
      next
    }
    
    # Unimos a un único string y parseamos con vroom (todas las columnas como character)
    txt <- paste0(lines_clean, collapse = "
")
    
    # Usamos vroom para lectura rápida; forzamos todas las columnas a character
    # y definimos los valores que deben ser NA.
    df <- vroom::vroom(I(txt), delim = ",", col_names = FALSE,
                       col_types = vroom::cols(.default = vroom::col_character()),
                       na = na_values, progress = FALSE)
    
    # renombrar columnas (en caso de que haya menos/más columnas, rellenará con NA)
    # si vroom devolviera más columnas, mantendremos las primeras 8 relevantes
    if (ncol(df) < 8) next
    if (ncol(df) > 8) df <- df[, 1:8]
    names(df) <- c("FECHA","HORA","TEMP","HUM","PNM","DD","FF","NOMBRE")
    
    out_list[[idx]] <- as.data.table(df)
    idx <- idx + 1L
  }
  
  # unir resultados del chunk (si no hay resultados devuelve data.table vacío)
  out_list <- out_list[!vapply(out_list, is.null, logical(1))]
  if (length(out_list) == 0) return(data.table::data.table())
  
  # usar rbindlist local para unir rápido dentro del worker
  data.table::rbindlist(out_list, fill = TRUE)
}

# ---------- Preparación y ejecución en paralelo ----------
files_all <- list.files(dir_origen, pattern = "\\.txt$", full.names = TRUE) %>% sort()
n_files <- length(files_all)
message("Archivos encontrados: ", n_files)

if (n_files == 0) stop("No se encontraron archivos .txt en ", dir_origen)

# Dividir archivos en nworkers grupos (chunks)
chunks <- split(files_all, rep_len(1:nworkers, length.out = n_files))

# Iniciar plan multisession (Windows)
plan(multisession, workers = nworkers)

# Ejecutar cada chunk en paralelo; cada worker procesa varios archivos secuencialmente
message("Procesando en paralelo...")
t0 <- Sys.time()
res_list <- furrr::future_map(chunks, process_files_chunk, .options = furrr_options(seed = TRUE), .progress = TRUE)
t1 <- Sys.time()
message("Tiempo total de parsing (paralelo): ", round(as.numeric(difftime(t1, t0, units = "secs")), 2), " seg")

# unir todos los resultados usando data.table::rbindlist (tolerante a tipos)
df_all_dt <- data.table::rbindlist(res_list, fill = TRUE, use.names = TRUE)
# convertir a tibble para tidyverse
df_all <- as_tibble(df_all_dt)

message("Registros leídos: ", nrow(df_all))
# Liberar plan (opcional)
plan(sequential)

# ---------- Conversión de tipos (después de combinar) ----------
# Convertimos columnas numéricas que estaban como character a numeric (seguro)
num_cols <- c("TEMP", "HUM", "PNM", "DD", "FF")
for (col in num_cols) {
  if (col %in% names(df_all)) {
    # Reemplazamos comas decimales por punto si existieran, y forzamos numeric
    df_all[[col]] <- df_all[[col]] %>%
      str_replace_all(",", ".") %>%
      na_if("") %>%
      as.numeric()
  }
}

# ---------- Merges adicionales (estaciones + precipitaciones) ----------
# Leer estaciones y precipitaciones (cuidando encoding)
estaciones <- readr::read_csv(dir_estaciones, locale = locale(encoding = "Latin1"), show_col_types = FALSE)

# Intentamos leer precipitaciones
precipitaciones <- readr::read_delim(dir_precipitaciones, delim = ",", locale = locale(encoding = "Latin1"), show_col_types = FALSE)

# Renombrar si existen las columnas esperadas
if (all(c("Estacion","Fecha") %in% names(precipitaciones))) {
  precipitaciones <- precipitaciones %>% rename(Nro = Estacion, FECHA_PRECIP = Fecha)
} else {
  message("Revisar columnas en precipitaciones, se esperaban 'Estacion' y 'Fecha'.")
}

# Formatear FECHA de precipitaciones a DDMMYYYY (como strings)
if ("FECHA_PRECIP" %in% names(precipitaciones)) {
  precipitaciones <- precipitaciones %>%
    mutate(FECHA = ymd(FECHA_PRECIP) %>% format("%d%m%Y")) %>%
    select(-FECHA_PRECIP)
}

# Coerce FECHA como character
df_all <- df_all %>% mutate(FECHA = as.character(FECHA))
precipitaciones <- precipitaciones %>% mutate(FECHA = as.character(FECHA))

# Join con estaciones por nombre
datos_completos <- df_all %>%
  left_join(estaciones %>% select(Nombre, Provincia, Altura, Nro, Latitud, Longitud),
            by = c("NOMBRE" = "Nombre"))

# Join con precipitaciones por Nro y FECHA
resultado_final <- datos_completos %>%
  left_join(precipitaciones %>% select(Nro, FECHA, Precipitacion (mm)),
            by = c("Nro", "FECHA"))

# Reordenar columnas
columnas_ordenadas <- c('FECHA','HORA','NOMBRE','Nro','Provincia','Latitud','Longitud',
                        'Altura','TEMP','HUM','PNM','DD','FF','Precipitacion (mm)')
resultado_final <- resultado_final %>% select(any_of(columnas_ordenadas))

# Guardar resultado final
readr::write_csv(resultado_final, archivo_salida_final, na = "")

message("Archivo generado exitosamente: ", archivo_salida_final)
message("Total de registros: ", nrow(resultado_final))
message("Estaciones incluidas: ", n_distinct(resultado_final$NOMBRE))
message("Registros con precipitación: ", sum(!is.na(resultado_final$Precipitacion (mm))))

# Limpiar variables grandes
rm(df_all, df_all_dt, res_list, chunks)

summary(resultado_final)
# FIN
