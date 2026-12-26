// Power Query (M) queries for loading all 8 exported ZSTD Parquet marts into Power BI Desktop.
// 1. Create a Text parameter named ExportFolderPath pointing to:
//    C:\path\to\velib\data\exports\parquet
// 2. Create a Blank Query per table below in Power Query Editor -> Advanced Editor.

// --- Parameter: ExportFolderPath ---
"C:\path\to\velib\data\exports\parquet" meta [IsParameterQuery=true, Type="Text", IsParameterQueryRequired=true]

// --- Query: dim_station ---
let
    Source = Parquet.Document(File.Contents(ExportFolderPath & "\dim_station.parquet"))
in
    Source

// --- Query: dim_date ---
let
    Source = Parquet.Document(File.Contents(ExportFolderPath & "\dim_date.parquet"))
in
    Source

// --- Query: mart_overview_daily ---
let
    Source = Parquet.Document(File.Contents(ExportFolderPath & "\mart_overview_daily.parquet"))
in
    Source

// --- Query: mart_station_reliability ---
let
    Source = Parquet.Document(File.Contents(ExportFolderPath & "\mart_station_reliability.parquet"))
in
    Source

// --- Query: mart_hourly_patterns ---
let
    Source = Parquet.Document(File.Contents(ExportFolderPath & "\mart_hourly_patterns.parquet"))
in
    Source

// --- Query: mart_weather_holiday_hourly ---
let
    Source = Parquet.Document(File.Contents(ExportFolderPath & "\mart_weather_holiday_hourly.parquet"))
in
    Source

// --- Query: mart_data_coverage_daily ---
let
    Source = Parquet.Document(File.Contents(ExportFolderPath & "\mart_data_coverage_daily.parquet"))
in
    Source

// --- Query: mart_interval_timeline ---
let
    Source = Parquet.Document(File.Contents(ExportFolderPath & "\mart_interval_timeline.parquet"))
in
    Source
