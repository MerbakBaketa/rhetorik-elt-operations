import csv
from typing import List, Optional

COPY_INTO_TABLE_SQL_FORMAT = '''COPY INTO {table}
FROM (
    SELECT
    {column_values}
FROM {stage}
)
FILE_FORMAT = (type = csv, skip_header=1, field_optionally_enclosed_by='"', trim_space=true)
'''

CREATE_TABLE_SQL_FORMAT = '''CREATE TRANSIENT TABLE {table}(
    {column_names}
)
'''

def generate_csv_create_table_sql(csv_file_path: str, table_name: str, csv_type: str = 'csv') -> str:
    columns = __read_first_line__columns_of_csv(csv_file_path, csv_type)
    column_names = ',\n    '.join(map(lambda x: f"{x} string", columns))

    return CREATE_TABLE_SQL_FORMAT.format(table=table_name, column_names=column_names)

def generate_csv_copy_into_table_sql(csv_file_path: str, table_name: str, external_stage: str, csv_type: str = 'csv') -> Optional[str]:
    columns = __read_first_line__columns_of_csv(csv_file_path, csv_type)
    column_values = ',\n    '.join(map(lambda x: f"${x[0]}::string AS {x[1]}", enumerate(columns, start=1)))

    return COPY_INTO_TABLE_SQL_FORMAT.format(table=table_name, stage=external_stage, column_values=column_values)



def __read_first_line__columns_of_csv(csv_file_path: str, csv_type: str) -> List[str]:
    delimiter = '\t' if csv_type == 'tsv' else ','
    with open(csv_file_path, newline='') as csvfile:
        csv_reader = csv.reader(csvfile, delimiter=delimiter)
        for row in csv_reader:
            return row
    raise RuntimeError("The provided csv file doesn't have any line")

if __name__ == '__main__':
    print(generate_csv_create_table_sql(csv_file_path='/Users/rhetorik/workspace/rhetorik-datalake/tmp/netfinder-intensify-export_2022-03-10/IntentsifyFranceExtract100322-Apr072022_1of14.xlsx.csv', table_name='NETFINDER_INTENSIFY_EXPORT', csv_type='csv'))
    print(generate_csv_copy_into_table_sql(csv_file_path='/Users/rhetorik/workspace/rhetorik-datalake/tmp/netfinder-intensify-export_2022-03-10/IntentsifyFranceExtract100322-Apr072022_1of14.xlsx.csv', table_name='NETFINDER_INTENSIFY_EXPORT', external_stage='@workspace/netfinder-intensify-export_2022-03-10/', csv_type='csv'))