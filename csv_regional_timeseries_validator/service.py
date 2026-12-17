import json
import os
import re
import csv
import uuid
import itertools
import time
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
from typing import Optional
from jsonschema import validate as jsonschema_validate
from jsonschema.exceptions import ValidationError, SchemaError

from jsonschema.validators import extend, Draft202012Validator

def number_type_checker(checker, instance):
    if isinstance(instance, str):
        try:
            float(instance)  # coercible
            return True
        except ValueError:
            return False
    return isinstance(instance, (int, float))

type_checker = Draft202012Validator.TYPE_CHECKER.redefine("number", number_type_checker)
CustomValidator = extend(Draft202012Validator, type_checker=type_checker)



class TemplateSchemaError(Exception):
    """Column/schema level problem. Always fatal, even when OMIT_INVALID_ROWS is set."""


class CaseInsensitiveDict(dict):
    def __init__(self, *args, **kwargs):
        super().__init__()
        self.update(*args, **kwargs)

    def __setitem__(self, key, value):
        super().__setitem__(key.lower(), value)

    def __getitem__(self, key):
        return super().__getitem__(key.lower())

    def __delitem__(self, key):
        super().__delitem__(key.lower())

    def __contains__(self, key):
        return super().__contains__(key.lower())

    def get(self, key, default=None):
        return super().get(key.lower(), default)

    def pop(self, key, default=None):
        return super().pop(key.lower(), default)

    def update(self, *args, **kwargs):
        for k, v in dict(*args, **kwargs).items():
            self[k] = v

    def setdefault(self, key, default=None):
        return super().setdefault(key.lower(), default)

# Example usage:
# case_insensitive_dict = CaseInsensitiveDict({'A': 1, 'b': 2})
# print(case_insensitive_dict['a'])  # Output: 1
# print(case_insensitive_dict['B'])  # Output: 2

# case_insensitive_dict['C'] = 3
# print(case_insensitive_dict['c'])  # Output: 3


def lower_header(iterator):
    """Lowercase only the header line so column matching is case-insensitive.
    Case of data values is handled per dimension, see `case_sensitive_dimensions`."""
    first = next(iterator, None)
    if first is not None:
        yield first.lower()
    yield from iterator



def register_validation_via_ipc(
    validated_filename: str,
    dataset_template_id: int,
    validated_metadata: dict,
    validation_supporting_filenames: list
) -> bool:
    """
    Registers validation by appending the task payload to a JSON registry file
    consumed by the parent wagt agent.
    """
    pod_id = os.environ["POD_ID"]
    registry_dir = f"/mnt/tmp/.wkube_agent/{pod_id}"
    registry_path = f"{registry_dir}/post_task_registry.json"

    os.makedirs(registry_dir, exist_ok=True)

    entry = {
        "action": "register-validation-with-filename",
        "payload": {
            "validated_filename": validated_filename,
            "dataset_template_id": dataset_template_id,
            "validated_metadata": validated_metadata,
            "validation_supporting_filenames": validation_supporting_filenames
        }
    }

    if os.path.exists(registry_path):
        with open(registry_path) as f:
            registry = json.load(f)
    else:
        registry = []

    registry.append(entry)

    with open(registry_path, "w") as f:
        json.dump(registry, f, indent=2)

    return True


class CsvRegionalTimeseriesVerificationService():
    def __init__(
        self,
        *,
        filename,
        dataset_template_id,
        job_token,
        csv_fieldnames: Optional[list[str]]=None,
        ram_required=4 * 1024**3,
        disk_required=6 * 1024**3,
        cores_required=1,
        original_filepath: Optional[str]=None
    ):   

        self.dataset_template_id = dataset_template_id

        self.filename = filename

        self.ram_required = ram_required
        self.disk_required = disk_required
        self.cores_required = cores_required

        self.csv_fieldnames = csv_fieldnames
        self.original_filepath = original_filepath
        
        # Remove csv extensiopn from filename and add validation.csv. filename is relative filepath
        self.temp_validated_filepath = (
            f"{self.filename.split('.csv')[0]}_validation.csv"
        )

        self.temp_sorted_filepath = (
            f"{self.filename.split('.csv')[0]}_sorted.csv"
        )

        self.errors = dict()
        self.invalid_row_count = 0
        self.valid_row_count = 0
    
    
    def get_map_documents(self, field_name):
        map_documents = self.rules.get(f'map_{field_name}')
        return map_documents


    def init_validation_metadata(self):
        self.validation_metadata = {
            f"{self.time_dimension}_meta": {
                "min_value": float('+inf'),
                "max_value": float('-inf')
            }
        }

    def set_csv_regional_validation_rules(self):
        import requests
        
        base_url = os.environ.get('ACC_JOB_GATEWAY_SERVER', '').rstrip('/')
        url = f"{base_url}/api/v1/ajob-cli/dataset-template-detail/{self.dataset_template_id}/"
        
        response = requests.get(url, verify=False)
        response.raise_for_status()
        dataset_template_details = response.json()
            
        self.rules =  dataset_template_details.get('rules')


        assert self.rules, \
            f"No dataset template rules found for dataset_template id: \
                {self.dataset_template_id}"
        
        self.time_dimension = self.rules['root_schema_declarations']['time_dimension']
        self.value_dimension = self.rules['root_schema_declarations']['value_dimension']

        self.unit_dimension = self.rules['root_schema_declarations']['unit_dimension']
        self.variable_dimension = self.rules['root_schema_declarations']['variable_dimension']

        self.region_dimension = self.rules['root_schema_declarations']['region_dimension']

        self.set_case_sensitivity_rules()

    def set_case_sensitivity_rules(self):
        """Dimensions listed in the optional `case_sensitive_dimensions` declaration must match
        the template exactly. All other dimensions are case-insensitive."""
        dimensions = self.rules['root_schema_declarations'].get('case_sensitive_dimensions')

        if not dimensions or dimensions == 'not defined':
            dimensions = []

        if not isinstance(dimensions, list):
            raise TemplateSchemaError(
                f"'case_sensitive_dimensions' must be a list of dimensions (found: {dimensions!r})"
            )

        self.case_sensitive_dimensions = {dimension.strip().lower() for dimension in dimensions}

        # {field: {lowercased map key: map key as spelled in the template}}
        self.template_spellings = {}
        for field in self.rules['root']['properties']:
            spellings = self.template_spellings[field.lower()] = {}
            for map_key in self.get_map_documents(field) or {}:
                spellings.setdefault(map_key.lower(), map_key)

    def is_case_sensitive(self, field):
        return field.lower() in self.case_sensitive_dimensions

    def normalize_case(self, field, value):
        """Case-insensitive dimensions take the template's spelling if the value is
        in the template map, and are lowercased otherwise."""
        if not isinstance(value, str) or self.is_case_sensitive(field):
            return value
        if value in (self.get_map_documents(field) or {}):
            return value
        lowered = value.lower()
        return self.template_spellings.get(field.lower(), {}).get(lowered, lowered)

    @staticmethod
    def fold_case(value):
        """Lowercase a string, or every string in a collection, for comparison."""
        if isinstance(value, str):
            return value.lower()
        if isinstance(value, (list, tuple, set, dict)):
            return [item.lower() if isinstance(item, str) else item for item in value]
        return value


    def preprocess_row(self, row, schema):
        """ Temporary row to validate array represented as string"""
        for field, rules in schema.get("properties", {}).items():
            if rules.get("type") == "array":
                splitter = rules.get("x-split")
                
                # Enforce: if 'x-split' exists, items must be strings
                if splitter:
                    item_type = rules.get("items", {}).get("type")
                    if item_type != "string":
                        raise TemplateSchemaError(
                            f"Field '{field}' uses x-split but its items are not strings (found: {item_type})"
                        )
                    # Apply splitting
                    row[field] = [part.strip() for part in row[field].split(splitter)] if row.get(field) else []
                else:
                    raise TemplateSchemaError(
                        f"Field '{field}' is an array but does not have 'x-split' rule defined in the schema."
        )
                
        return row
       
    
    def get_value_from__mapping_pointers(self, pointer_array, root_schema, row):
        value = None
        for pointer in pointer_array:
            if pointer.startswith('&'):
                value = root_schema[pointer[1:]]
            elif pointer.startswith('{') and pointer.endswith('}'):
                if value:
                    value = value[row[pointer[1:-1]]]
                else:
                    value = row[pointer[1:-1]]

            else:
                value = value[pointer]
        return value
    
    def validate_row_data(self, row):
        # Strip stray leading/trailing whitespace (e.g. 'growing_stock ') from all string values
        row = CaseInsensitiveDict({k: v.strip() if isinstance(v, str) else v for k, v in row.items()})
        for field in row:
            row[field] = self.normalize_case(field, row[field])

        validation_row = self.preprocess_row(row.copy(), self.rules['root'])
        for field, value in validation_row.items():
            if isinstance(value, list):
                validation_row[field] = [self.normalize_case(field, item) for item in value]

        try:
            CustomValidator(
                validation_row,
                self.rules.get('root'),
            )

        except SchemaError as schema_error:
           
            raise TemplateSchemaError(
                f"Schema itself is not valid with template id. Template id: {self.dataset_template_id}. Original exception: {str(schema_error)}"
            )
        except ValidationError as validation_error:
            raise ValueError(
                f"Invalid data. Template id: {self.dataset_template_id}. Data: {str(validation_error)}. Original exception: {str(validation_error)}"
            )
        

        for key in self.rules['root']['properties']:
            map_documents = self.get_map_documents(key)

            if map_documents:
                if type(validation_row[key]) == list:
                    for item in validation_row[key]:
                        if item not in map_documents:
                            raise ValueError(f"'{item}' must be one of {map_documents.keys()}" )
                elif validation_row[key] not in map_documents:
                    raise ValueError(f"'{validation_row[key]}' must be one of {map_documents.keys()}" )

        extra_template_validators = self.rules.get('template_validators')

        if extra_template_validators and extra_template_validators != 'not defined':
                
            for row_key in extra_template_validators.keys():
                lhs = row[row_key]
                case_sensitive = self.is_case_sensitive(row_key)
                comparable = (lambda value: value) if case_sensitive else self.fold_case

                condition_object = extra_template_validators[row_key]

                for condition in condition_object.keys():
                
                    if condition in ['value_equals', 'is_subset_of_map']:
                    
                        rhs_value_pointer = condition_object[condition]

                        rhs = self.get_value_from__mapping_pointers(rhs_value_pointer, self.rules, validation_row)

                        if condition == 'value_equals':
                            if comparable(lhs) != comparable(rhs):
                                raise ValueError(
                                    f'{lhs} in {row_key} column must be equal to {rhs}.'
                                )
                        
                        if condition == 'is_subset_of_map':
                            if comparable(lhs) not in comparable(rhs):
                                raise ValueError(
                                    f'{lhs} in {row_key} column must be member of {rhs}.'
                                )
                        
                    elif condition == 'regex':
                        directive = condition_object[condition]

                        regexf = directive['regexf']
                        fcontext = directive["fcontext"]

                        resolved_fcontext = {"lhs": lhs}

                        for key in fcontext:
                            key_pointer = fcontext[key]

                            print(f"Resolving key: {key} with pointer: {key_pointer}")

                            resolved_fcontext[key] = self.get_value_from__mapping_pointers(key_pointer, self.rules, validation_row)
                        
                        pattern = regexf.format(**resolved_fcontext)

                        if not re.match(pattern, lhs.strip(), 0 if case_sensitive else re.IGNORECASE):
                            raise ValueError(f"Value {lhs}  did not match pattern {pattern}")

        # Harvest metadata only after the row has passed every check
        for key in self.rules['root']['properties']:
            
            # TODO we will remote this whole block of metadata preparation thing.
            if self.rules['root']['properties'][key]['type'] == 'array':
                continue

            if key in [self.variable_dimension, self.unit_dimension]:
                continue

            if key == self.time_dimension:
                if float(row[key]) < self.validation_metadata[
                    f"{self.time_dimension}_meta"
                ]["min_value"]:
                    self.validation_metadata[
                        f"{self.time_dimension}_meta"
                    ]["min_value"] = float(row[key])

                if float(row[key]) > self.validation_metadata[
                    f"{self.time_dimension}_meta"
                ]["max_value"]:
                    self.validation_metadata[
                        f"{self.time_dimension}_meta"
                    ]["max_value"] = float(row[key])

            if key == self.value_dimension:
                continue


                
        
            if self.validation_metadata.get(key):
                if len(self.validation_metadata[key]) <= 1000: #limit harvest
                    self.validation_metadata[key].add(row[key])

            else:
                self.validation_metadata[key] = set([row[key]])

        if self.validation_metadata.get('variable-unit'):
            if len(self.validation_metadata['variable-unit']) <= 1000: #limit harvest
                    self.validation_metadata['variable-unit'].add((row[self.variable_dimension], row[self.unit_dimension]))
        else:
            self.validation_metadata['variable-unit'] = set([
                (row[self.variable_dimension], row[self.unit_dimension])
            ])


        return validation_row, row 
          
    def validate_csv_columns(self, fieldnames):
        root_schema = self.rules['root']
        required_columns = root_schema.get('required') or list(root_schema.get('properties', {}))

        csv_columns = [column.strip().lower() for column in (fieldnames or [])]
        missing_columns = [
            column for column in required_columns if column.lower() not in csv_columns
        ]

        if missing_columns:
            raise TemplateSchemaError(
                f"CSV columns do not match template. Template id: {self.dataset_template_id}. "
                f"Missing columns: {missing_columns}. CSV columns: {csv_columns}"
            )

    def get_validated_rows(self):
        with open(self.filename, encoding="utf-8-sig") as csvfile:
            reader = csv.DictReader(
                csvfile if self.csv_fieldnames else lower_header(csvfile),
                fieldnames=[name.lower() for name in self.csv_fieldnames] if self.csv_fieldnames else None,
                restkey='restkeys', 
                restval='restvals'
            )

            self.validate_csv_columns(reader.fieldnames)

            for row in reader:
                row.pop('restkeys', None)
                row.pop('restvals', None)

                if not any(value.strip() for value in row.values()):
                    print("Empty row detected, skipping...")
                    continue

                try:
                    validation_row, original_row = self.validate_row_data(row)
                    self.valid_row_count += 1
                    yield validation_row, original_row
                except TemplateSchemaError:
                    raise
                except Exception as err:
                    self.invalid_row_count += 1
                    if len(self.errors) <= 50:
                        self.errors[str(err)] = str(row)

    
    def create_validated_file(self):
        # Prepare final header order
        headers = self.rules['root']['properties'].copy()

        self.validated_headers = []

        final_dimensions_order = self.rules['root_schema_declarations'].get('final_dimensions_order')

        if final_dimensions_order:
            for item in final_dimensions_order:
                if item in headers:
                    if item not in [self.time_dimension, self.value_dimension]:
                        self.validated_headers.append(item)
        else:
            raise ValueError("'final_dimensions_order' in template is required")
        
        for item in headers:
            used_headers = self.validated_headers + [self.time_dimension, self.value_dimension]
            if item not in used_headers:
                self.validated_headers.append(item)
        
        self.validated_headers = self.validated_headers + [self.time_dimension, self.value_dimension]
        # End final order preparation

        rows = self.get_validated_rows()

        passed_rows = self.create_associated_parquet(rows)

        for _ in passed_rows:
            pass
        
    
    def delete_local_file(self, filepath):
        if os.path.exists(filepath):
            os.remove(filepath)

    def create_associated_parquet(self, rows):
        chunk = []
        rows_written = 0
        chunksize = 100_000
        parquet_writer = None

        for validation_row, original_row in rows:
            chunk.append(validation_row)
            if len(chunk) >= chunksize:
                df = pd.DataFrame(chunk)
                df = self._process_dataframe(df)  # defined below
                table = self._convert_to_arrow_table(df)

                if parquet_writer is None:
                    parquet_writer = pq.ParquetWriter(
                        self.temp_sorted_filepath + '.parquet',
                        table.schema,
                        compression='snappy'
                    )
                else:
                    table = table.cast(parquet_writer.schema)
                parquet_writer.write_table(table)
                rows_written += len(chunk)
                print(f"Processed chunk of {len(chunk)} rows. Total written: {rows_written}")
                chunk = []

            yield validation_row, original_row

        if chunk:
            df = pd.DataFrame(chunk)
            df = self._process_dataframe(df)
            table = self._convert_to_arrow_table(df)
            if parquet_writer is None:
                parquet_writer = pq.ParquetWriter(
                    self.temp_sorted_filepath + '.parquet',
                    table.schema,
                    compression='snappy'
                )
            else:
                table = table.cast(parquet_writer.schema)
            parquet_writer.write_table(table)
            rows_written += len(chunk)

        if parquet_writer:
            parquet_writer.close()
        print(f"✅ Total rows written: {rows_written}")

    def _process_dataframe(self, df):
        for col in df.columns:
            if col == self.value_dimension:
                df[col] = df[col].astype('float32')
            elif df[col].apply(lambda x: isinstance(x, list)).all():
                # Leave list columns as-is
                continue
            elif df[col].dtype == object:
                df[col] = df[col].astype('category')
        return df

    def _convert_to_arrow_table(self, df):
        arrays = {}
        for col in df.columns:
            first_val = next((x for x in df[col] if x is not None), None)
            if isinstance(first_val, list):
                arrays[col] = pa.array(df[col], type=pa.list_(pa.string()))
            elif col == self.value_dimension:
                arrays[col] = pa.array(df[col], type=pa.float32())
            else:
                arrays[col] = pa.array(df[col])
        return pa.Table.from_arrays(
            list(arrays.values()), 
            names=list(arrays.keys())
        )

    
                
    def __call__(self):
        # print("Sleeping for 1 hour")
        # time.sleep(3600)
        self.set_csv_regional_validation_rules()

        self.init_validation_metadata()

        temp_files = [
            self.temp_validated_filepath,
            self.temp_sorted_filepath,
            f"{self.temp_sorted_filepath}.parquet",
        ]

        try:
            self.create_validated_file()
            print('File validated against rules.')

            if self.errors:
                print("\n" + "!" * 80)
                print("!!! INVALID DATA DETECTED !!!".center(80))
                print("!" * 80)
                for error_msg, row_data in self.errors.items():
                    print(f"\n--- ERROR ---")
                    print(f"Details: {error_msg}")
                    print(f"Row Data: {row_data}")
                print("\n" + "!" * 80)

                omit_invalid_rows = os.environ.get('OMIT_INVALID_ROWS') in ['True', 'true', '1', 'TRUE']
                if not omit_invalid_rows:
                    raise ValueError("Invalid data: Data does not comply with template rules.")

                print(f"OMIT_INVALID_ROWS is set. Omitted {self.invalid_row_count} invalid row(s); continuing with {self.valid_row_count} valid row(s).")
                if not self.valid_row_count:
                    raise ValueError("Invalid data: No valid rows left after omitting invalid rows.")

            verify_only = True if os.environ.get('VERIFY_ONLY') in ['True', 'true', '1', 'TRUE'] else False
            if verify_only:
                print('Validation complete. Validation not registered in server as VERIFY_ONLY is set.')
                return


            print("Sorting and generating CSV using Parquet...")
            import pyarrow.compute as pc
            import pyarrow.csv as pa_csv

            t_start = time.time()
            parquet_filepath = self.temp_sorted_filepath + '.parquet'
            print(f"Loading Parquet file '{parquet_filepath}' into memory...")
            table = pq.read_table(parquet_filepath)
            print(f"✅ Loaded Parquet file in {time.time() - t_start:.2f}s")

            # Select columns in the required order
            table = table.select(self.validated_headers)

            # Build a temporary table containing indices of dictionary columns to sort efficiently without high memory usage
            t_prep = time.time()
            print("Preparing temporary table for sorting by dictionary indices...")
            temp_columns = {}
            for col_name in table.schema.names:
                col = table.column(col_name)
                if isinstance(col.type, pa.DictionaryType):
                    temp_columns[col_name] = col.combine_chunks().indices
                else:
                    temp_columns[col_name] = col

            temp_table = pa.Table.from_pydict(temp_columns)
            print(f"✅ Prepared temporary table in {time.time() - t_prep:.2f}s")

            # Sort by all validated headers except the value column and list-type columns
            t_sort = time.time()
            print("Sorting table in memory by indices...")
            sort_keys = []
            for col in self.validated_headers[:-1]:
                col_type = table.schema.field(col).type
                if pa.types.is_list(col_type) or pa.types.is_large_list(col_type):
                    print(f"Skipping list-type column '{col}' from sort keys")
                    continue
                sort_keys.append((col, "ascending"))

            sorted_indices = pc.sort_indices(temp_table, sort_keys=sort_keys)
            sorted_table = table.take(sorted_indices)
            print(f"✅ Sorted table in {time.time() - t_sort:.2f}s")

            # Write directly to the sorted CSV
            t_csv = time.time()
            print("Writing sorted CSV...")
            # Convert list columns back to their x-split string representation for CSV output
            columns_to_cast = {}
            for col_name in sorted_table.schema.names:
                col_type = sorted_table.schema.field(col_name).type
                if pa.types.is_list(col_type) or pa.types.is_large_list(col_type):
                    prop = self.rules.get("root", {}).get("properties", {}).get(col_name, {})
                    splitter = prop.get("x-split", ",")
                    items = [sorted_table.column(col_name)]
                    joined_strs = [splitter.join(x.as_py()) if x.as_py() else "" for x in items[0]]
                    columns_to_cast[col_name] = pa.array(joined_strs, type=pa.string())
            if columns_to_cast:
                sorted_table = sorted_table.drop(list(columns_to_cast.keys()))
                for name, arr in columns_to_cast.items():
                    sorted_table = sorted_table.append_column(pa.field(name, pa.string()), arr)
            pa_csv.write_csv(sorted_table, self.temp_sorted_filepath)
            print(f"✅ Wrote sorted CSV in {time.time() - t_csv:.2f}s")
            print(f"🎉 Parquet-based sorting and CSV export completed in {time.time() - t_start:.2f}s")

            from pathlib import Path

            Path(self.temp_sorted_filepath).replace(
                Path(self.filename)
            )
            print('File replaced')

            s3_parquet_filename = f"{self.original_filepath}.parquet"

            if s3_parquet_filename.startswith("/"):
                s3_parquet_filename = '/'.join(s3_parquet_filename.split("/")[2:])
            else:
                s3_parquet_filename = '/'.join(s3_parquet_filename.split("/")[1:])


            
            dest = Path(f"{self.filename}.parquet")
           
            if dest.exists():
                
                # print(f"\nERROR: Could not remove existing validation supporting file '{dest}'.")
                # print("This file already exists and is locked. Either the dataset has already been validated,")
                # print("or another validation process is still running. Please check the Accelerator portal")
                # print("and remove any existing validation for this dataset before retrying.")
                
                # raise ValueError

                # Path(dest).replace(
                #                 Path(f"{self.temp_sorted_filepath}.parquet")
                # )

                Path(f"{self.temp_sorted_filepath}.parquet").rename(dest)
            else:
                            
                Path(f"{self.temp_sorted_filepath}.parquet").rename(dest)

            # Monkey patch serializer
            def monkey_patched_json_encoder_default(encoder, obj):
                if isinstance(obj, set):
                    return list(obj)
                return json.JSONEncoder.default(encoder, obj)

            json.JSONEncoder.default = monkey_patched_json_encoder_default
            # Monkey patch serializer

            register_validation_via_ipc(
                self.original_filepath,
                int(self.dataset_template_id),
                self.validation_metadata,
                [f"{self.original_filepath}.parquet"]
            )
            print('Validation complete')

        finally:
            for f in temp_files:
                self.delete_local_file(f)

   