import os
import csv
import json
import pytest
from unittest.mock import patch
from service import CsvRegionalTimeseriesVerificationService, TemplateSchemaError


TEMPLATE_ID = 999


class TestPathwaysRealData:
    """Integration-style tests with the real Pathways CSV + template, network mocked."""

    def test_validates_all_rows_successfully(
        self, pathways_template, pathways_csv_path, requests_mock
    ):
        os.environ["VERIFY_ONLY"] = "True"
        os.environ["ACC_JOB_GATEWAY_SERVER"] = "http://fake-gateway:8000"

        url = (
            f"{os.environ['ACC_JOB_GATEWAY_SERVER']}"
            f"/api/v1/ajob-cli/dataset-template-detail/{TEMPLATE_ID}/"
        )
        requests_mock.get(url, json={"rules": pathways_template})

        svc = CsvRegionalTimeseriesVerificationService(
            filename=pathways_csv_path,
            dataset_template_id=TEMPLATE_ID,
            job_token="test-token",
            original_filepath="Pathways_8p1_G4M.csv",
        )

        svc()

        assert len(svc.errors) == 0, f"Unexpected errors: {svc.errors}"

    @patch("service.register_validation_via_ipc", return_value=True)
    def test_full_pipeline_sort_with_list_column(
        self, mock_ipc, pathways_template, requests_mock, tmp_path
    ):
        os.environ.pop("VERIFY_ONLY", None)
        os.environ["ACC_JOB_GATEWAY_SERVER"] = "http://fake-gateway:8000"

        url = (
            f"{os.environ['ACC_JOB_GATEWAY_SERVER']}"
            f"/api/v1/ajob-cli/dataset-template-detail/{TEMPLATE_ID}/"
        )
        requests_mock.get(url, json={"rules": pathways_template})

        csv_path = tmp_path / "test_data.csv"
        with open(str(csv_path), "w", newline="", encoding="utf-8-sig") as f:
            writer = csv.writer(f)
            writer.writerow(["model", "scenario", "region", "variable", "item", "units", "year", "value"])
            writer.writerow(["g4m", "baseline", "de00", "area", "all|fl|forest", "ha", "2000", "5000000.0"])
            writer.writerow(["g4m", "baseline", "de00", "area", "all|fl|forest", "ha", "2001", "5100000.0"])
            writer.writerow(["g4m", "baseline", "at00", "area", "all|fl|forest", "ha", "2000", "3836906.5"])
            writer.writerow(["g4m", "baseline", "at00", "area", "all|fl|forest", "ha", "2001", "3842404.75"])

        svc = CsvRegionalTimeseriesVerificationService(
            filename=str(csv_path),
            dataset_template_id=TEMPLATE_ID,
            job_token="test-token",
            original_filepath="test_data.csv",
        )

        svc()

        assert len(svc.errors) == 0, f"Unexpected errors: {svc.errors}"
        assert csv_path.exists(), "Original file should retain sorted content after replace"

    

class TestCaseSensitivityAndWhitespace:
    """Only `case_sensitive_dimensions` must match the template's case; stray whitespace is stripped."""

    def _service(self, pathways_template, requests_mock, case_sensitive_dimensions=None):
        if case_sensitive_dimensions is not None:
            pathways_template["root_schema_declarations"][
                "case_sensitive_dimensions"
            ] = case_sensitive_dimensions
        os.environ["ACC_JOB_GATEWAY_SERVER"] = "http://fake-gateway:8000"
        url = (
            f"{os.environ['ACC_JOB_GATEWAY_SERVER']}"
            f"/api/v1/ajob-cli/dataset-template-detail/{TEMPLATE_ID}/"
        )
        requests_mock.get(url, json={"rules": pathways_template})
        svc = CsvRegionalTimeseriesVerificationService(
            filename="unused.csv",
            dataset_template_id=TEMPLATE_ID,
            job_token="test-token",
        )
        svc.set_csv_regional_validation_rules()
        svc.init_validation_metadata()
        return svc

    def _row(self, **overrides):
        row = {
            "model": "g4m", "scenario": "baseline", "region": "de00",
            "variable": "area", "item": "all|fl|forest", "units": "ha",
            "year": "2000", "value": "5.0",
        }
        row.update(overrides)
        return row

    def test_surrounding_whitespace_is_stripped(self, pathways_template, requests_mock):
        svc = self._service(pathways_template, requests_mock)
        validation_row, _ = svc.validate_row_data(
            self._row(model="g4m ", variable=" area", item="all | fl|forest ")
        )
        assert validation_row["model"] == "g4m"
        assert validation_row["variable"] == "area"
        assert validation_row["item"] == ["all", "fl", "forest"]

    @pytest.mark.parametrize("dimensions", [None, [], "not defined", ["model", "not_a_column"]])
    def test_unlisted_dimension_ignores_case(self, pathways_template, requests_mock, dimensions):
        svc = self._service(pathways_template, requests_mock, dimensions)
        validation_row, row = svc.validate_row_data(
            self._row(region="DE00", item="All|FL", units="Mha")
        )
        assert validation_row["region"] == row["region"] == "de00"
        assert validation_row["item"] == ["all", "fl"]
        assert validation_row["units"] == "mha"
        assert svc.validation_metadata["region"] == {"de00"}

    @pytest.mark.parametrize("dimension", ["region", "Region"])
    def test_listed_dimension_rejects_case_mismatch(self, pathways_template, requests_mock, dimension):
        svc = self._service(pathways_template, requests_mock, [dimension])
        with pytest.raises(ValueError, match="DE00"):
            svc.validate_row_data(self._row(region="DE00"))
        # Other dimensions stay case-insensitive
        svc.validate_row_data(self._row(model="G4M"))

    def test_listed_array_dimension_rejects_case_mismatch(self, pathways_template, requests_mock):
        svc = self._service(pathways_template, requests_mock, ["item"])
        with pytest.raises(ValueError, match="FL"):
            svc.validate_row_data(self._row(item="all|FL"))

    def test_unlisted_dimension_takes_template_spelling(self, pathways_template, requests_mock):
        pathways_template["map_region"]["UK00"] = {"name": "UK", "description": ""}
        svc = self._service(pathways_template, requests_mock)
        validation_row, _ = svc.validate_row_data(self._row(region="uk00"))
        assert validation_row["region"] == "UK00"

    @pytest.mark.parametrize("validator", [
        {"value_equals": ["&map_variable", "{variable}", "unit"]},
        {"is_subset_of_map": ["&map_variable", "{variable}", "units"]},
        {"regex": {"regexf": "^{unit}$", "fcontext": {"unit": ["&map_variable", "{variable}", "unit"]}}},
    ])
    def test_template_validators_follow_case_sensitivity(self, pathways_template, requests_mock, validator):
        pathways_template["map_variable"]["area"].update(unit="Mha", units=["Mha"])
        pathways_template["template_validators"] = {"units": validator}

        svc = self._service(pathways_template, requests_mock)
        svc.validate_row_data(self._row(units="MHA"))

        svc = self._service(pathways_template, requests_mock, ["units"])
        svc.validate_row_data(self._row(units="Mha"))
        with pytest.raises(ValueError, match="MHA"):
            svc.validate_row_data(self._row(units="MHA"))

    def test_non_list_declaration_is_rejected(self, pathways_template, requests_mock):
        with pytest.raises(TemplateSchemaError, match="case_sensitive_dimensions"):
            self._service(pathways_template, requests_mock, "region")

    def test_header_case_ignored_and_values_preserved(self, pathways_template, requests_mock, tmp_path):
        svc = self._service(pathways_template, requests_mock, ["units"])
        csv_path = tmp_path / "mixed_header.csv"
        csv_path.write_text(
            "MODEL,Scenario,REGION,Variable,Item,Units,Year,Value\n"
            "g4m,baseline,at00,area,all|fl|forest,Mha,2000,1.5\n",
            encoding="utf-8",
        )
        svc.filename = str(csv_path)
        rows = list(svc.get_validated_rows())

        assert svc.errors == {}
        validation_row, _ = rows[0]
        assert validation_row["region"] == "at00"
        assert validation_row["units"] == "Mha"
