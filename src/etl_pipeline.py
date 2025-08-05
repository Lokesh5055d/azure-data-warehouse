import pandas as pd
import pyodbc
from azure.storage.blob import BlobServiceClient
from azure.identity import DefaultAzureCredential
import logging
from datetime import datetime, timedelta
import json

class DataWarehouseETL:
    def __init__(self, config):
        self.config = config
        self.credential = DefaultAzureCredential()
        self.blob_client = BlobServiceClient(
            account_url=config['storage_account_url'],
            credential=self.credential
        )
        self.setup_logging()
    
    def setup_logging(self):
        logging.basicConfig(
            level=logging.INFO,
            format='%(asctime)s - %(levelname)s - %(message)s'
        )
        self.logger = logging.getLogger(__name__)
    
    def extract_from_source(self, source_config):
        """Extract data from various source systems"""
        try:
            if source_config['type'] == 'sql_server':
                return self.extract_from_sql_server(source_config)
            elif source_config['type'] == 'api':
                return self.extract_from_api(source_config)
            elif source_config['type'] == 'file':
                return self.extract_from_file(source_config)
            else:
                raise ValueError(f"Unsupported source type: {source_config['type']}")
        except Exception as e:
            self.logger.error(f"Error extracting from {source_config['name']}: {str(e)}")
            raise
    
    def extract_from_sql_server(self, config):
        """Extract data from SQL Server"""
        connection_string = (
            f"DRIVER={{ODBC Driver 17 for SQL Server}};"
            f"SERVER={config['server']};"
            f"DATABASE={config['database']};"
            f"Authentication=ActiveDirectoryMsi"
        )
        
        with pyodbc.connect(connection_string) as conn:
            # Get incremental data based on last load timestamp
            last_load = self.get_last_load_timestamp(config['table'])
            
            query = f"""
                SELECT * FROM {config['table']}
                WHERE modified_date > ?
                ORDER BY modified_date
            """
            
            df = pd.read_sql(query, conn, params=[last_load])
            self.logger.info(f"Extracted {len(df)} records from {config['table']}")
            return df
    
    def extract_from_api(self, config):
        """Extract data from REST API"""
        import requests
        
        headers = {
            'Authorization': f"Bearer {config['api_key']}",
            'Content-Type': 'application/json'
        }
        
        response = requests.get(config['url'], headers=headers)
        response.raise_for_status()
        
        data = response.json()
        df = pd.json_normalize(data)
        
        self.logger.info(f"Extracted {len(df)} records from API {config['name']}")
        return df
    
    def extract_from_file(self, config):
        """Extract data from file (CSV, JSON, etc.)"""
        blob_client = self.blob_client.get_blob_client(
            container=config['container'],
            blob=config['file_path']
        )
        
        blob_data = blob_client.download_blob().readall()
        
        if config['format'] == 'csv':
            df = pd.read_csv(pd.io.common.BytesIO(blob_data))
        elif config['format'] == 'json':
            data = json.loads(blob_data)
            df = pd.json_normalize(data)
        else:
            raise ValueError(f"Unsupported file format: {config['format']}")
        
        self.logger.info(f"Extracted {len(df)} records from file {config['file_path']}")
        return df
    
    def transform_data(self, df, transformation_config):
        """Apply data transformations"""
        try:
            # Data cleansing
            df = self.clean_data(df, transformation_config.get('cleaning', {}))
            
            # Business rules
            df = self.apply_business_rules(df, transformation_config.get('business_rules', {}))
            
            # Data validation
            self.validate_data(df, transformation_config.get('validation', {}))
            
            self.logger.info(f"Transformed data: {len(df)} records")
            return df
            
        except Exception as e:
            self.logger.error(f"Error during transformation: {str(e)}")
            raise
    
    def clean_data(self, df, cleaning_config):
        """Apply data cleansing rules"""
        # Remove duplicates
        if cleaning_config.get('remove_duplicates', False):
            initial_count = len(df)
            df = df.drop_duplicates()
            self.logger.info(f"Removed {initial_count - len(df)} duplicate records")
        
        # Handle missing values
        if 'fill_na' in cleaning_config:
            for column, value in cleaning_config['fill_na'].items():
                if column in df.columns:
                    df[column] = df[column].fillna(value)
        
        # Data type conversions
        if 'data_types' in cleaning_config:
            for column, dtype in cleaning_config['data_types'].items():
                if column in df.columns:
                    df[column] = df[column].astype(dtype)
        
        return df
    
    def apply_business_rules(self, df, business_rules):
        """Apply business transformation rules"""
        # Add derived columns
        if 'derived_columns' in business_rules:
            for column_name, expression in business_rules['derived_columns'].items():
                df[column_name] = df.eval(expression)
        
        # Filter records
        if 'filters' in business_rules:
            for filter_expr in business_rules['filters']:
                df = df.query(filter_expr)
        
        # Add audit columns
        df['load_timestamp'] = datetime.now()
        df['source_system'] = business_rules.get('source_system', 'Unknown')
        
        return df
    
    def validate_data(self, df, validation_config):
        """Validate data quality"""
        errors = []
        
        # Check required columns
        if 'required_columns' in validation_config:
            missing_columns = set(validation_config['required_columns']) - set(df.columns)
            if missing_columns:
                errors.append(f"Missing required columns: {missing_columns}")
        
        # Check data ranges
        if 'ranges' in validation_config:
            for column, range_config in validation_config['ranges'].items():
                if column in df.columns:
                    min_val, max_val = range_config['min'], range_config['max']
                    invalid_count = len(df[(df[column] < min_val) | (df[column] > max_val)])
                    if invalid_count > 0:
                        errors.append(f"Column {column}: {invalid_count} values out of range [{min_val}, {max_val}]")
        
        # Check null percentages
        if 'max_null_percentage' in validation_config:
            for column, max_null_pct in validation_config['max_null_percentage'].items():
                if column in df.columns:
                    null_pct = (df[column].isnull().sum() / len(df)) * 100
                    if null_pct > max_null_pct:
                        errors.append(f"Column {column}: {null_pct:.2f}% null values exceeds threshold {max_null_pct}%")
        
        if errors:
            error_msg = "Data validation failed:\n" + "\n".join(errors)
            raise ValueError(error_msg)
    
    def load_to_warehouse(self, df, target_config):
        """Load data to Azure Synapse Analytics"""
        try:
            connection_string = (
                f"DRIVER={{ODBC Driver 17 for SQL Server}};"
                f"SERVER={self.config['synapse_server']};"
                f"DATABASE={self.config['synapse_database']};"
                f"Authentication=ActiveDirectoryMsi"
            )
            
            with pyodbc.connect(connection_string) as conn:
                # Load to staging table first
                staging_table = f"staging.{target_config['table']}_staging"
                
                # Truncate staging table
                conn.execute(f"TRUNCATE TABLE {staging_table}")
                
                # Bulk insert to staging
                df.to_sql(
                    staging_table.split('.')[1],
                    conn,
                    schema='staging',
                    if_exists='append',
                    index=False,
                    method='multi'
                )
                
                # Execute merge/upsert procedure
                merge_proc = target_config.get('merge_procedure')
                if merge_proc:
                    conn.execute(f"EXEC {merge_proc}")
                
                conn.commit()
                self.logger.info(f"Loaded {len(df)} records to {target_config['table']}")
                
        except Exception as e:
            self.logger.error(f"Error loading to warehouse: {str(e)}")
            raise
    
    def get_last_load_timestamp(self, table_name):
        """Get the last successful load timestamp for incremental loading"""
        # This would typically query a control table
        # For demo purposes, return yesterday
        return datetime.now() - timedelta(days=1)
    
    def run_etl_pipeline(self, pipeline_config):
        """Execute the complete ETL pipeline"""
        try:
            self.logger.info(f"Starting ETL pipeline: {pipeline_config['name']}")
            
            # Extract
            source_data = {}
            for source in pipeline_config['sources']:
                source_data[source['name']] = self.extract_from_source(source)
            
            # Transform
            for transform in pipeline_config['transformations']:
                source_df = source_data[transform['source']]
                transformed_df = self.transform_data(source_df, transform)
                source_data[transform['output_name']] = transformed_df
            
            # Load
            for target in pipeline_config['targets']:
                target_df = source_data[target['source']]
                self.load_to_warehouse(target_df, target)
            
            self.logger.info(f"ETL pipeline completed successfully: {pipeline_config['name']}")
            
        except Exception as e:
            self.logger.error(f"ETL pipeline failed: {str(e)}")
            raise

# Example usage
if __name__ == "__main__":
    config = {
        'storage_account_url': 'https://yourstorageaccount.blob.core.windows.net',
        'synapse_server': 'your-synapse-workspace.sql.azuresynapse.net',
        'synapse_database': 'your_dwh_database'
    }
    
    etl = DataWarehouseETL(config)
    
    # Example pipeline configuration
    pipeline_config = {
        'name': 'Customer Data Pipeline',
        'sources': [
            {
                'name': 'customer_source',
                'type': 'sql_server',
                'server': 'source-server.database.windows.net',
                'database': 'source_db',
                'table': 'customers'
            }
        ],
        'transformations': [
            {
                'source': 'customer_source',
                'output_name': 'customer_transformed',
                'cleaning': {
                    'remove_duplicates': True,
                    'fill_na': {'phone': 'Unknown'},
                    'data_types': {'customer_id': 'str'}
                },
                'business_rules': {
                    'source_system': 'CRM',
                    'derived_columns': {
                        'full_name': 'first_name + " " + last_name'
                    }
                },
                'validation': {
                    'required_columns': ['customer_id', 'first_name', 'last_name'],
                    'max_null_percentage': {'email': 10}
                }
            }
        ],
        'targets': [
            {
                'source': 'customer_transformed',
                'table': 'DimCustomer',
                'merge_procedure': 'dwh.LoadDimCustomer'
            }
        ]
    }
    
    etl.run_etl_pipeline(pipeline_config)