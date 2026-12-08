#!/usr/bin/env python3
# -*- coding: utf-8 -*-

"""
Script para analizar el rendimiento del sistema con diferentes números de consumidores.
Compara datos de rendimiento entre diferentes configuraciones (1, 2 o 3 consumidores).
"""

import os
import pandas as pd
import matplotlib.pyplot as plt
import numpy as np
import re
from datetime import datetime
import argparse

# Configuración
RESULTS_DIR = "./data/results"
ANALYSIS_DIR = os.path.join(RESULTS_DIR, "analysis")
PERFORMANCE_FILE = "performance_results.csv"
METRICS_FILE = "detailed_metrics.csv"
LOG_FILE = "performance_experiment.log"
SPARK_LOG_FILE = "spark_processor.log"

# Crear directorio para análisis si no existe
os.makedirs(ANALYSIS_DIR, exist_ok=True)

def extract_consumer_count(filename):
    """Extrae el número de consumidores del nombre del archivo"""
    match = re.search(r'_(\d+)consumers\.csv$', filename)
    if match:
        return int(match.group(1))
    return 1  # Por defecto, si no se especifica

def load_performance_data(file_path):
    """Carga datos de rendimiento desde CSV"""
    try:
        df = pd.read_csv(file_path)
        
        # Mapear las columnas del CSV a nombres estándar para el análisis
        column_mapping = {
            'Rate': 'rate',
            'Generated': 'generated',
            'Sent': 'sent',
            'Expected': 'expected',
            'Success_Rate': 'success_rate',
            'Throughput': 'throughput',
            'Test_Duration': 'duration',
            'Lag': 'lag',
            'Num_Consumers': 'num_consumers',
            'Num_Producers': 'num_producers',
            'Producer_Instance': 'producer_instance',
            'Experiment_ID': 'experiment_id',
            'Timestamp': 'timestamp'
        }
        
        # Renombrar columnas si existen
        df.rename(columns=column_mapping, inplace=True)
        
        # Limpiar columnas de porcentaje (remover % y convertir a float)
        if 'success_rate' in df.columns:
            df['success_rate'] = df['success_rate'].str.rstrip('%').astype('float')
        
        # Calcular eventos por segundo si no existe
        if 'events_per_second' not in df.columns and 'throughput' in df.columns:
            df['events_per_second'] = df['throughput']
        
        # Verificar columnas esenciales
        required_columns = ['rate', 'sent', 'expected', 'throughput']
        
        if not all(col in df.columns for col in required_columns):
            print(f"Advertencia: El archivo {file_path} no tiene todas las columnas esperadas.")
            print(f"Columnas disponibles: {df.columns.tolist()}")
            print(f"Columnas requeridas: {required_columns}")
            return None
            
        return df
    except Exception as e:
        print(f"Error al cargar {file_path}: {str(e)}")
        import traceback
        traceback.print_exc()
        return None

def analyze_consumer_scaling():
    """Analiza el rendimiento con diferentes números de consumidores"""
    # Buscar archivos de resultados para diferentes configuraciones
    performance_files = []
    
    # Buscar archivos de rendimiento con el formato performance_results_Xconsumers.csv
    for file in os.listdir(RESULTS_DIR):
        if file.startswith("performance_results_") and file.endswith("consumers.csv"):
            file_path = os.path.join(RESULTS_DIR, file)
            num_consumers = extract_consumer_count(file)
            performance_files.append((file_path, num_consumers))
    
    # Si no hay archivos específicos, usar el archivo predeterminado
    default_file = os.path.join(RESULTS_DIR, PERFORMANCE_FILE)
    if not performance_files and os.path.exists(default_file):
        performance_files.append((default_file, 1))
    
    if not performance_files:
        print("No se encontraron archivos de resultados para analizar.")
        return
        
    # Cargar datos de cada archivo
    dfs = []
    for file_path, num_consumers in performance_files:
        df = load_performance_data(file_path)
        if df is not None:
            df['num_consumers'] = num_consumers
            dfs.append(df)
    
    if not dfs:
        print("No se pudieron cargar datos de ningún archivo.")
        return
        
    # Combinar todos los dataframes
    all_data = pd.concat(dfs, ignore_index=True)
    
    # Análisis comparativo
    plt.figure(figsize=(15, 10))
    
    # Gráfico 1: Eventos por segundo vs. Tasa de generación para diferentes números de consumidores
    plt.subplot(2, 2, 1)
    for num_consumers in sorted(all_data['num_consumers'].unique()):
        subset = all_data[all_data['num_consumers'] == num_consumers]
        plt.plot(subset['rate'], subset['events_per_second'], 
                marker='o', linestyle='-', label=f'{num_consumers} consumidor{"es" if num_consumers > 1 else ""}')
    
    plt.xlabel('Tasa de generación (eventos/seg)')
    plt.ylabel('Eventos procesados por segundo')
    plt.title('Rendimiento por número de consumidores')
    plt.grid(True)
    plt.legend()
    
    # Gráfico 2: Tasa de éxito vs. Tasa de generación
    plt.subplot(2, 2, 2)
    for num_consumers in sorted(all_data['num_consumers'].unique()):
        subset = all_data[all_data['num_consumers'] == num_consumers]
        plt.plot(subset['rate'], subset['success_rate'], 
                marker='o', linestyle='-', label=f'{num_consumers} consumidor{"es" if num_consumers > 1 else ""}')
    
    plt.xlabel('Tasa de generación (eventos/seg)')
    plt.ylabel('Tasa de éxito (%)')
    plt.title('Tasa de éxito por número de consumidores')
    plt.grid(True)
    plt.legend()
    plt.axhline(y=100, color='r', linestyle='--', alpha=0.3, label='100%')
    
    # Gráfico 3: Lag (retraso) vs. Tasa de generación
    plt.subplot(2, 2, 3)
    for num_consumers in sorted(all_data['num_consumers'].unique()):
        subset = all_data[all_data['num_consumers'] == num_consumers]
        plt.plot(subset['rate'], subset['lag'].abs(), 
                marker='o', linestyle='-', label=f'{num_consumers} consumidor{"es" if num_consumers > 1 else ""}')
    
    plt.xlabel('Tasa de generación (eventos/seg)')
    plt.ylabel('Lag absoluto (eventos)')
    plt.title('Lag por número de consumidores')
    plt.grid(True)
    plt.legend()
    
    # Gráfico 4: Porcentaje de mejora relativo a 1 consumidor
    plt.subplot(2, 2, 4)
    base_consumer = 1
    if base_consumer in all_data['num_consumers'].unique():
        base_df = all_data[all_data['num_consumers'] == base_consumer]
        base_rates = base_df['rate'].unique()
        
        for num_consumers in sorted(all_data['num_consumers'].unique()):
            if num_consumers == base_consumer:
                continue
                
            improvements = []
            rates = []
            
            for rate in base_rates:
                base_perf = base_df[base_df['rate'] == rate]['events_per_second'].values
                current_df = all_data[(all_data['num_consumers'] == num_consumers) & (all_data['rate'] == rate)]
                
                if not current_df.empty and len(base_perf) > 0:
                    current_perf = current_df['events_per_second'].values[0]
                    base_perf_val = base_perf[0]
                    
                    if base_perf_val > 0:
                        improvement = ((current_perf - base_perf_val) / base_perf_val) * 100
                        improvements.append(improvement)
                        rates.append(rate)
            
            if improvements:
                plt.plot(rates, improvements, marker='o', linestyle='-', 
                        label=f'{num_consumers} consumidores vs. {base_consumer}')
    
        plt.xlabel('Tasa de generación (eventos/seg)')
        plt.ylabel('Mejora de rendimiento (%)')
        plt.title('Mejora relativa a un solo consumidor')
        plt.grid(True)
        plt.legend()
    
    plt.tight_layout()
    output_file = os.path.join(ANALYSIS_DIR, f'consumer_scaling_analysis_{datetime.now().strftime("%Y%m%d_%H%M%S")}.png')
    plt.savefig(output_file)
    print(f"Gráfico guardado en: {output_file}")
    
    # Crear y guardar tabla resumen
    summary = []
    for num_consumers in sorted(all_data['num_consumers'].unique()):
        subset = all_data[all_data['num_consumers'] == num_consumers]
        
        # Calcular promedios para cada métrica importante
        avg_throughput = subset['events_per_second'].mean()
        max_throughput = subset['events_per_second'].max()
        avg_success_rate = subset['success_rate'].mean()
        avg_lag = subset['lag'].abs().mean()
        max_rate_tested = subset['rate'].max()
        
        summary.append({
            'Consumidores': num_consumers,
            'Throughput Promedio': round(avg_throughput, 2),
            'Throughput Máximo': round(max_throughput, 2),
            'Tasa Éxito Promedio (%)': round(avg_success_rate, 2),
            'Lag Promedio': round(avg_lag, 2),
            'Tasa Máxima Probada': max_rate_tested
        })
    
    summary_df = pd.DataFrame(summary)
    summary_file = os.path.join(ANALYSIS_DIR, f'consumer_scaling_summary_{datetime.now().strftime("%Y%m%d_%H%M%S")}.csv')
    summary_df.to_csv(summary_file, index=False)
    print(f"Resumen guardado en: {summary_file}")
    
    return all_data

def main():
    """Función principal"""
    parser = argparse.ArgumentParser(description='Analiza el rendimiento del sistema con diferentes números de consumidores')
    parser.add_argument('--show', action='store_true', help='Mostrar gráficos (además de guardarlos)')
    args = parser.parse_args()
    
    print("Analizando rendimiento con diferentes números de consumidores...")
    data = analyze_consumer_scaling()
    
    if args.show and data is not None:
        plt.show()
    
if __name__ == '__main__':
    main()