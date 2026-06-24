"""
Exploración de datos (EDA) - DataMart S.A.S.
Ejecutar antes de construir el pipeline para entender las fuentes.
"""
import pandas as pd


# ── CSV 1: data.csv ───────────────────────────────────────────────────────────
print("=" * 60)
print("CSV 1: data.csv")
print("=" * 60)

df1 = pd.read_csv('data/data.csv', encoding='latin1')

print(f"\nDimensiones: {df1.shape}")
print(f"\nColumnas: {df1.columns.tolist()}")
print(f"\nTipos de dato:\n{df1.dtypes}")
print(f"\nNulos por columna:\n{df1.isnull().sum()}")
print(f"\nDuplicados: {df1.duplicated().sum()}")
print(f"\nMuestra:\n{df1.head(3)}")
print(f"\nEstadísticas numéricas:\n{df1.describe()}")
print(f"\nValores únicos en Quantity (muestra): {sorted(df1['Quantity'].unique())[:10]}")
print(f"\nCantidades negativas: {(df1['Quantity'] < 0).sum()}")
print(f"\nUnitPrice <= 0: {(df1['UnitPrice'] <= 0).sum()}")
print(f"\nPaíses únicos: {df1['Country'].nunique()}")

# ── CSV 2: online_retail.csv ──────────────────────────────────────────────────
print("\n" + "=" * 60)
print("CSV 2: online_retail.csv")
print("=" * 60)

df2 = pd.read_csv('data/online_retail.csv', encoding='latin1')

print(f"\nDimensiones: {df2.shape}")
print(f"\nColumnas: {df2.columns.tolist()}")
print(f"\nTipos de dato:\n{df2.dtypes}")
print(f"\nNulos por columna:\n{df2.isnull().sum()}")
print(f"\nDuplicados: {df2.duplicated().sum()}")
print(f"\nMuestra:\n{df2.head(3)}")
print(f"\nEstadísticas numéricas:\n{df2.describe()}")
print(f"\nCantidades negativas: {(df2.iloc[:, 3] < 0).sum()}")
print(f"\nPaíses únicos: {df2.iloc[:, 7].nunique()}")

# ── Solapamiento de fechas entre fuentes ─────────────────────────────────────
print("\n" + "=" * 60)
print("Análisis de solapamiento entre fuentes")
print("=" * 60)

df1['InvoiceDate'] = pd.to_datetime(df1['InvoiceDate'])
print(f"\nCSV 1 - Rango de fechas: {df1['InvoiceDate'].min()} → {df1['InvoiceDate'].max()}")

date_col2 = df2.columns[4]
df2[date_col2] = pd.to_datetime(df2[date_col2])
print(f"CSV 2 - Rango de fechas: {df2[date_col2].min()} → {df2[date_col2].max()}")