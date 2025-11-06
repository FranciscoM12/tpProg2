# smn_data_parallel.R
# Procesamiento paralelo de muchos archivos .txt en Windows
# Usa tidyverse + furrr + vroom + stringi + data.table
# ------------------------------------------------

options(scipen = 999)
rm(list = ls())

# ---- Librerías ----
library(rstudioapi)
library(tidyverse)
library(furrr)
library(vroom)
library(stringi)
library(data.table)
library(lubridate)

# ---- Configuración de rutas ----
setwd(file.path(dirname(rstudioapi::getSourceEditorContext()$path), ""))

ruta_base <- paste0(getwd(), "/data/")
dir_origen <- paste0(ruta_base, "smn-data-day")
dir_estaciones <- paste0(ruta_base, "smn-estaciones/smn_estaciones.csv")
dir_precipitaciones <- paste0(ruta_base, "smn-precipitaciones/smn_precipitaciones.txt")
archivo_salida_final <- "datos_meteorologicos_completos.csv"

# ---- Núcleos ----
available_cores <- future::availableCores()
nworkers <- max(1, available_cores - 1)
message("Cores disponibles: ", available_cores, " -> usando workers = ", nworkers)

# ---- Valores NA ----
na_values <- c("S/D", "NA", "null", "")

# ---- Función para procesar un chunk de archivos ----
process_files_chunk <- function(files) {
  all_data <- list()
  
  for (f in files) {
    try({
      lines <- readr::read_lines(f, locale = locale(encoding = "Latin1"))
      if (length(lines) <= 2) next
      lines <- lines[-c(1, 2)]
      
      # Limpieza
      lines <- stringi::stri_replace_all_regex(lines, "\\s{2,}", ",")
      lines <- trimws(lines)
      lines <- lines[lines != ""]
      bad_lines <- !grepl("^\\d{8},", lines)
      
      if (any(bad_lines)) {
        for (i in which(bad_lines)) {
          if (i > 1) {
            lines[i - 1] <- paste0(lines[i - 1], " ", lines[i])
            lines[i] <- NA_character_
          }
        }
        lines <- lines[!is.na(lines)]
      }
      
      
      comma_counts <- stringi::stri_count_fixed(lines, ",")
      lines <- lines[comma_counts >= 7]
      if (length(lines) == 0) next
      
      txt <- paste0(lines, collapse = "\n")
      
      df <- vroom::vroom(I(txt), delim = ",", col_names = FALSE,
                         col_types = vroom::cols(.default = vroom::col_character()),
                         na = na_values, progress = FALSE)
      
      df$file <- basename(f)
      
      
      if ("X9" %in% names(df)) {
        df <- df %>%
          mutate(
            X8 = ifelse(!is.na(X9) & X9 != "",
                        paste0(X8, X9),
                        X8)
          ) %>%
          select(-X9)  # eliminar la columna basura
      }
      all_data[[f]] <- df
    }, silent = TRUE)
  }
  
  bind_rows(all_data)
}

# ---- Lectura de archivos en paralelo ----
files_all <- list.files(dir_origen, pattern = "\\.txt$", full.names = TRUE) %>% sort()
n_files <- length(files_all)
if (n_files == 0) stop("No se encontraron archivos .txt en ", dir_origen)
message("Archivos encontrados: ", n_files)

chunks <- split(files_all, rep_len(1:nworkers, length.out = n_files))
plan(multisession, workers = nworkers)

message("Procesando en paralelo...")
t0 <- Sys.time()
res_list <- furrr::future_map(chunks, process_files_chunk, .options = furrr_options(seed = TRUE), .progress = TRUE)
t1 <- Sys.time()
message("Tiempo total de parsing (paralelo): ", round(as.numeric(difftime(t1, t0, units = "secs")), 2), " seg")

# ---- Combinar resultados ----
df_all <- data.table::rbindlist(res_list, fill = TRUE, use.names = TRUE) %>% as_tibble()
plan(sequential)
message("Registros leídos: ", nrow(df_all))

df_all <- df_all %>%
  mutate(
    X8 = gsub(",", "", X8),                      # sacar comas internas
    X8 = gsub("\\s+", " ", X8),                  # colapsar espacios extra
    X8 = trimws(X8),                             # quitar espacios al borde
    X8 = gsub("\\bMILITA\\b", "MILITAR", X8),    # corregir palabras cortadas
    X8 = gsub("\\bSEC\\b", "SECO", X8),
    X8 = gsub("\\bPE\\b", "PEÑA", X8),
    X8 = gsub("\\bNAO\\b", "AERO", X8),
    X8 = gsub("\\bO\\b", "AERO", X8),
    X8 = gsub("\\bR AERO\\b", "AERO", X8),
    X8 = gsub("\\bÑA AERO\\b", "PEÑA AERO", X8)
  )

df_all <- df_all %>%
  filter(!X8 %in% c("R AERO", "O", "NAO", "ÑA AERO", "}", "NAR AERO")) %>%
  filter(!grepl("^\\s*$", X8))  # elimina si queda vacía

# ---- Renombrar columnas ----
# Si los archivos tienen columnas tipo X1..X8, renombramos a las estándar SMN:
colnames(df_all)[1:8] <- c("FECHA", "HORA", "TEMP", "HUM", "PNM", "DD", "FF", "NOMBRE")

# ---- Conversión de tipos ----
df_all <- df_all %>%
  mutate(
    FECHA = as.character(FECHA),
    HORA = as.character(HORA),
    NOMBRE = as.character(NOMBRE),
    TEMP = as.numeric(str_replace(TEMP, ",", ".")),
    HUM = as.numeric(str_replace(HUM, ",", ".")),
    PNM = as.numeric(str_replace(PNM, ",", ".")),
    DD = as.numeric(str_replace(DD, ",", ".")),
    FF = as.numeric(str_replace(FF, ",", "."))
  )

# ---- Leer estaciones ----
estaciones <- readr::read_csv(dir_estaciones, locale = locale(encoding = "Latin1"), show_col_types = FALSE)

# ---- Leer precipitaciones ----
precipitaciones <- readr::read_delim(dir_precipitaciones, delim = ",", locale = locale(encoding = "Latin1"), show_col_types = FALSE)
if (all(c("Estacion", "Fecha") %in% names(precipitaciones))) {
  precipitaciones <- precipitaciones %>% rename(Nro = Estacion, FECHA_PRECIP = Fecha)
} else {
  message("Revisar columnas en precipitaciones, se esperaban 'Estacion' y 'Fecha'.")
}

if ("FECHA_PRECIP" %in% names(precipitaciones)) {
  precipitaciones <- precipitaciones %>%
    mutate(FECHA = ymd(FECHA_PRECIP) %>% format("%d%m%Y")) %>%
    select(-FECHA_PRECIP)
}

# ---- Join con estaciones ----
datos_completos <- df_all %>%
  left_join(
    estaciones %>% select(Nombre, Provincia, Altura, Nro, Latitud, Longitud),
    by = c("NOMBRE" = "Nombre")
  )

# ---- Join con precipitaciones ----
precipitaciones <- precipitaciones %>% rename(Precipitacion_mm = `Precipitacion (mm)`) %>%
  mutate(FECHA = as.character(FECHA))

resultado_final <- datos_completos %>%
  left_join(precipitaciones %>% select(Nro, FECHA, Precipitacion_mm), by = c("Nro", "FECHA"))

# ---- Reordenar columnas ----
columnas_ordenadas <- c(
  "FECHA", "HORA", "NOMBRE", "Nro", "Provincia", "Latitud", "Longitud",
  "Altura", "TEMP", "HUM", "PNM", "DD", "FF", "Precipitacion_mm"
)
resultado_final <- resultado_final %>% select(any_of(columnas_ordenadas))

# ---- Guardar ----
readr::write_csv(resultado_final, archivo_salida_final, na = "")
message("Archivo generado exitosamente: ", archivo_salida_final)
message("Total de registros: ", nrow(resultado_final))
message("Estaciones incluidas: ", n_distinct(resultado_final$NOMBRE))
message("Registros con precipitación: ", sum(!is.na(resultado_final$Precipitacion_mm)))

# ---- Limpiar ----
rm(df_all, res_list, chunks)

summary(resultado_final)
unique(resultado_final$NOMBRE[!is.na(resultado_final$NOMBRE)])
unique(df_all$X8)
