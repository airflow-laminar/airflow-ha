import json
from datetime import UTC, datetime, time, timedelta
from types import SimpleNamespace
from typing import TYPE_CHECKING, Any, cast
from unittest.mock import MagicMock, patch
from zoneinfo import ZoneInfo

import pytest
from jinja2.sandbox import SandboxedEnvironment

from airflow_ha import SUPPRESS_ALERT_XCOM_KEY, Action, HighAvailabilityOperator, Result
from airflow_ha.operator import _callable_wrapper, _choose_branch

if TYPE_CHECKING:
    from airflow.utils.context import Context


class TestHighAvailabilityOperator:
    def test_instantiation(self, operator: HighAvailabilityOperator):
        assert operator.upstream_list == []
        assert operator.downstream_list == [operator.decide_task]
        assert operator.retrigger_fail in operator.decide_task.downstream_list
        assert operator.retrigger_pass in operator.decide_task.downstream_list
        assert operator.stop_pass in operator.decide_task.downstream_list
        assert operator.stop_fail in operator.decide_task.downstream_list
        assert operator.trigger_rule == "none_failed"

    def test_pool_passthrough(self, operator: HighAvailabilityOperator):
        assert operator.pool == "test-pool"
        assert operator.decide_task.pool == "test-pool"
        assert operator.retrigger_fail.pool == "test-pool"
        assert operator.retrigger_pass.pool == "test-pool"
        assert operator.stop_pass.pool == "test-pool"
        assert operator.stop_fail.pool == "test-pool"

    @pytest.mark.parametrize(
        "callback_name", ["on_failure_callback", "on_retry_callback", "on_execute_callback", "on_success_callback", "on_skipped_callback"]
    )
    @pytest.mark.parametrize("as_list", [False, True])
    def test_explicit_callbacks_apply_to_generated_tasks(self, operator, callback_name, as_list):
        callback = lambda context: None
        supplied: dict[str, Any] = {callback_name: [callback] if as_list else callback}
        expected = supplied.copy()
        sensor = HighAvailabilityOperator(
            task_id="callback_task", dag=operator.dag, python_callable=lambda **kwargs: (Result.PASS, Action.STOP), **supplied
        )
        for task in (sensor, sensor.decide_task, sensor.retrigger_pass, sensor.retrigger_fail, sensor.stop_pass, sensor.stop_fail, sensor._fail):
            actual = getattr(task, callback_name)
            assert (actual if isinstance(actual, list) else [actual]) == [callback]
        assert supplied == expected

    def test_generated_tasks_inherit_default_callbacks(self, operator):
        from airflow_pydantic.airflow import DAG

        callback = lambda context: None
        dag = DAG(dag_id="inherited_callbacks", schedule=None, default_args={"on_failure_callback": [callback]})
        sensor = HighAvailabilityOperator(task_id="callback_task", dag=dag, python_callable=lambda **kwargs: (Result.PASS, Action.STOP))
        for task in (sensor, sensor.decide_task, sensor.retrigger_pass, sensor.retrigger_fail, sensor.stop_pass, sensor.stop_fail, sensor._fail):
            assert task.on_failure_callback == [callback]

    def test_retrigger_callbacks_override_parent_callbacks(self, operator):
        parent_callback = lambda context: None
        pass_callback = lambda context: None
        fail_callback = lambda context: None
        sensor = HighAvailabilityOperator(
            task_id="callback_task",
            dag=operator.dag,
            python_callable=lambda **kwargs: (Result.PASS, Action.STOP),
            on_failure_callback=parent_callback,
            pass_trigger_kwargs={"on_failure_callback": [pass_callback]},
            fail_trigger_kwargs={"on_failure_callback": [fail_callback]},
        )
        assert sensor.retrigger_pass.on_failure_callback == [pass_callback]
        assert sensor.retrigger_fail.on_failure_callback == [fail_callback]
        for task in (sensor.stop_fail, sensor._fail):
            actual = task.on_failure_callback
            assert (actual if isinstance(actual, list) else [actual]) == [parent_callback]

    def test_retrigger_conf_uses_airflow_3_template_context(self, operator: HighAvailabilityOperator):
        start_date = datetime(2025, 1, 1, tzinfo=UTC)
        context = {
            "dag_run": SimpleNamespace(conf={}, start_date=start_date),
            "ti": SimpleNamespace(),
        }
        environment = SandboxedEnvironment()

        rendered = {key: environment.from_string(value).render(context) for key, value in operator.retrigger_fail.conf.items()}

        assert rendered == {
            "test_task-retrigger": "1",
            "test_task-referencedate": start_date.isoformat(),
        }

    def test_check_end_conditions_default(self, operator: HighAvailabilityOperator):
        dag_run_mock = MagicMock()
        params_mock = MagicMock()
        dag_run_mock.conf.get.side_effect = [
            # airflow_ha_force_run
            False,
            # startdate
            datetime(2025, 1, 1, tzinfo=UTC).isoformat(),
            # retrigger
            0,
        ]
        params_mock.get.side_effect = [
            # force-run
            False,
            # force-runtime
            None,
            # force-endtime
            None,
            # maxretrigger
            None,
        ]
        assert operator.check_end_conditions(dag_run=dag_run_mock, params=params_mock) is None

    def test_check_end_conditions_force(self, operator: HighAvailabilityOperator):
        dag_run_mock = MagicMock()
        params_mock = MagicMock()
        dag_run_mock.conf.get.side_effect = [
            # airflow_ha_force_run
            True,
            # startdate
            datetime(2025, 1, 1, tzinfo=UTC).isoformat(),
            # retrigger
            0,
        ]
        params_mock.get.side_effect = [
            # force-run
            False,
            # force-runtime
            None,
            # force-endtime
            None,
            # maxretrigger
            None,
        ]
        assert operator.check_end_conditions(dag_run=dag_run_mock, params=params_mock) is None

    def test_check_end_conditions_runtime(self, operator: HighAvailabilityOperator):
        now = datetime.now(tz=UTC)
        yesterday_now = now - timedelta(days=1)
        yesterday_now_almost = now - timedelta(hours=23, minutes=59, seconds=59)

        dag_run_mock = MagicMock()
        params_mock = MagicMock()
        dag_run_mock.conf.get.side_effect = [
            # airflow_ha_force_run
            False,
            # startdate
            yesterday_now_almost.isoformat(),
            # retrigger
            0,
            # airflow_ha_force_run
            False,
            # startdate
            yesterday_now.isoformat(),
            # retrigger
            0,
        ]
        params_mock.get.side_effect = [
            # force-run
            False,
            # force-runtime
            timedelta(days=1),
            # force-endtime
            None,
            # maxretrigger
            None,
            # force-run
            False,
            # force-runtime
            timedelta(days=1),
            # force-endtime
            None,
            # maxretrigger
            None,
        ]
        assert operator.check_end_conditions(dag_run=dag_run_mock, params=params_mock) is None
        assert operator.check_end_conditions(dag_run=dag_run_mock, params=params_mock) == (Result.PASS, Action.STOP)

    def test_check_end_conditions_endtime(self, operator: HighAvailabilityOperator):
        with patch("airflow_ha.operator.datetime") as mock_datetime:
            now = datetime.now(tz=UTC)
            one_second_ago = now - timedelta(seconds=1)
            mock_datetime.combine = datetime.combine
            mock_datetime.fromisoformat = datetime.fromisoformat
            mock_datetime.now.return_value = one_second_ago

            dag_run_mock = MagicMock()
            params_mock = MagicMock()
            dag_run_mock.conf.get.side_effect = [
                # airflow_ha_force_run
                False,
                # startdate
                one_second_ago.isoformat(),
                # retrigger
                0,
                # airflow_ha_force_run
                False,
                # startdate
                one_second_ago.isoformat(),
                # retrigger
                0,
            ]
            params_mock.get.side_effect = [
                # force-run
                False,
                # force-runtime
                None,
                # force-endtime
                now.time(),
                # maxretrigger
                None,
                # force-run
                False,
                # force-runtime
                None,
                # force-endtime
                now.time(),
                # maxretrigger
                None,
            ]
            assert operator.check_end_conditions(dag=operator.dag, dag_run=dag_run_mock, params=params_mock) is None
            mock_datetime.now.return_value = now
            assert operator.check_end_conditions(dag=operator.dag, dag_run=dag_run_mock, params=params_mock) == (Result.PASS, Action.STOP)

    @pytest.mark.parametrize("seconds,expected", [(60, None), (5, (Result.PASS, Action.STOP)), (0, (Result.PASS, Action.STOP)), (None, None)])
    def test_runtime_json_override_uses_sensor_task_id(self, operator, seconds, expected):
        now = datetime(2025, 1, 15, 17, tzinfo=UTC)
        sensor = HighAvailabilityOperator(
            task_id="runtime_override", dag=operator.dag, python_callable=lambda **kwargs: (Result.PASS, Action.CONTINUE), runtime=3600
        )
        context = {
            "dag_run": SimpleNamespace(conf={}, data_interval_end=now - timedelta(seconds=30)),
            "params": {"runtime_override-force-runtime": seconds},
        }
        with patch("airflow_ha.operator.datetime") as clock:
            clock.now.return_value = now
            assert sensor.check_end_conditions(**context) == expected
            assert sensor.check_end_conditions(task_id=sensor.task_id, **context) == expected

    @pytest.mark.parametrize(
        "cutoff,expected",
        [("11:59:00", (Result.PASS, Action.STOP)), ("12:00:00", (Result.PASS, Action.STOP)), ("12:01:00", None), (None, None)],
    )
    def test_endtime_json_override_uses_dag_timezone(self, operator, cutoff, expected):
        now = datetime(2025, 1, 15, 17, tzinfo=UTC)
        sensor = HighAvailabilityOperator(
            task_id="endtime_override", dag=operator.dag, python_callable=lambda **kwargs: (Result.PASS, Action.CONTINUE), endtime=time(13)
        )
        context = {
            "dag": SimpleNamespace(timezone=ZoneInfo("America/New_York")),
            "dag_run": SimpleNamespace(conf={}, data_interval_end=now),
            "params": {"endtime_override-force-endtime": cutoff},
        }
        with patch("airflow_ha.operator.datetime") as clock:
            clock.now.return_value = now
            clock.combine = datetime.combine
            assert sensor.check_end_conditions(**context) == expected
            assert sensor.check_end_conditions(task_id=sensor.task_id, **context) == expected

    def test_force_run_bypasses_json_time_overrides(self, operator):
        assert (
            operator.check_end_conditions(
                dag_run=SimpleNamespace(conf={}, data_interval_end=datetime.now(tz=UTC)),
                params={"test_task-force-run": True, "test_task-force-runtime": 0, "test_task-force-endtime": "00:00:00"},
            )
            is None
        )

    def test_check_end_conditions_maxretrigger(self, operator: HighAvailabilityOperator):
        dag_run_mock = MagicMock()
        params_mock = MagicMock()
        dag_run_mock.conf.get.side_effect = [
            # airflow_ha_force_run
            False,
            # startdate
            None,
            # retrigger
            0,
            # airflow_ha_force_run
            False,
            # startdate
            None,
            # retrigger
            1,
        ]
        params_mock.get.side_effect = [
            # force-run
            False,
            # force-runtime
            None,
            # force-endtime
            None,
            # maxretrigger
            1,
            # force-run
            False,
            # force-runtime
            None,
            # force-endtime
            None,
            # maxretrigger
            1,
        ]
        assert operator.check_end_conditions(dag_run=dag_run_mock, params=params_mock) is None
        assert operator.check_end_conditions(dag_run=dag_run_mock, params=params_mock) == (None, Action.STOP)

    def test_choose_branch(self):
        task_instance_mock = MagicMock()
        branch_choices = {
            (Result.PASS, Action.RETRIGGER): "a",
            (Result.PASS, Action.STOP): "b",
            (Result.FAIL, Action.RETRIGGER): "c",
            (Result.FAIL, Action.STOP): "d",
        }

        # missing result
        task_instance_mock.xcom_pull.return_value = None
        res = _choose_branch(
            task_instance=task_instance_mock, branch_choices=branch_choices, task_id="test_task", check_end_conditions=lambda **kwargs: None
        )
        assert res == "c"

        # pass, stop
        task_instance_mock.xcom_pull.return_value = (Result.PASS, Action.STOP)
        res = _choose_branch(
            task_instance=task_instance_mock, branch_choices=branch_choices, task_id="test_task", check_end_conditions=lambda **kwargs: None
        )
        assert res == "b"
        task_instance_mock.xcom_pull.return_value = (Result.FAIL, Action.RETRIGGER)
        res = _choose_branch(
            task_instance=task_instance_mock, branch_choices=branch_choices, task_id="test_task", check_end_conditions=lambda **kwargs: None
        )
        assert res == "c"
        task_instance_mock.xcom_pull.return_value = (Result.FAIL, Action.STOP)
        res = _choose_branch(
            task_instance=task_instance_mock, branch_choices=branch_choices, task_id="test_task", check_end_conditions=lambda **kwargs: None
        )
        assert res == "d"

        # end conditions met
        res = _choose_branch(
            task_instance=task_instance_mock,
            branch_choices=branch_choices,
            task_id="test_task",
            check_end_conditions=lambda **kwargs: (Result.PASS, Action.STOP),
        )
        assert res == "b"

        # retrigger exceeded
        res = _choose_branch(
            task_instance=task_instance_mock,
            branch_choices=branch_choices,
            task_id="test_task",
            check_end_conditions=lambda **kwargs: (None, Action.STOP),
        )
        assert res == "d"

    @pytest.mark.parametrize("result", [Result.PASS, Result.FAIL])
    @pytest.mark.parametrize("action", [Action.STOP, Action.RETRIGGER, Action.CONTINUE])
    def test_choose_branch_retrigger_exhausted_preserves_result(self, result, action):
        task_instance = MagicMock()
        task_instance.xcom_pull.return_value = (result, action)
        branch_choices = {
            (Result.PASS, Action.RETRIGGER): "retrigger-pass",
            (Result.PASS, Action.STOP): "stop-pass",
            (Result.FAIL, Action.RETRIGGER): "retrigger-fail",
            (Result.FAIL, Action.STOP): "stop-fail",
        }
        assert (
            _choose_branch(
                task_instance=task_instance,
                branch_choices=branch_choices,
                task_id="test_task",
                check_end_conditions=lambda **kwargs: (None, Action.STOP),
            )
            == branch_choices[(result, Action.STOP)]
        )

    @pytest.mark.parametrize("check_result", [None, (), {}, ("invalid", "retrigger"), ("pass", "invalid"), ("pass", "stop", "extra")])
    @pytest.mark.parametrize("exhausted", [False, True])
    def test_choose_branch_missing_or_malformed_result_fails(self, check_result, exhausted):
        task_instance = MagicMock()
        task_instance.xcom_pull.return_value = check_result
        branch_choices = {
            (Result.PASS, Action.RETRIGGER): "retrigger-pass",
            (Result.PASS, Action.STOP): "stop-pass",
            (Result.FAIL, Action.RETRIGGER): "retrigger-fail",
            (Result.FAIL, Action.STOP): "stop-fail",
        }
        assert _choose_branch(
            task_instance=task_instance,
            branch_choices=branch_choices,
            task_id="test_task",
            check_end_conditions=lambda **kwargs: (None, Action.STOP) if exhausted else None,
        ) == ("stop-fail" if exhausted else "retrigger-fail")

    @pytest.mark.parametrize("result", [Result.PASS, Result.FAIL])
    def test_choose_branch_timeout_preserves_last_health_result(self, operator, result):
        from airflow.exceptions import AirflowSensorTimeout

        task_instance = MagicMock()
        values = {}
        task_instance.xcom_push.side_effect = lambda key, value: values.update({key: value})
        task_instance.xcom_pull.side_effect = lambda key, task_ids: values.get(key)
        sensor = HighAvailabilityOperator(
            task_id="timeout_task",
            dag=operator.dag,
            python_callable=lambda **kwargs: (result, Action.CONTINUE),
            timeout=0,
        )
        context = {
            "task_instance": task_instance,
            "ti": task_instance,
            "dag_run": SimpleNamespace(conf={}, data_interval_end=datetime.now(tz=UTC)),
            "params": {},
        }
        with pytest.raises(AirflowSensorTimeout):
            sensor.execute(context=cast("Context", context))
        expected = sensor.retrigger_pass if result == Result.PASS else sensor.retrigger_fail
        assert sensor.decide_task.python_callable(**context) == expected.task_id
        context["dag_run"].conf["timeout_task-retrigger"] = 1
        context["params"]["timeout_task-force-maxretrigger"] = 1
        expected = sensor.stop_pass if result == Result.PASS else sensor.stop_fail
        assert sensor.decide_task.python_callable(**context) == expected.task_id

    def test_callable_wrapper(self):
        task_instance_mock = MagicMock()

        # malformed
        res = _callable_wrapper(
            task_instance=task_instance_mock, python_callable=lambda **kwargs: (None, Action.CONTINUE), check_end_conditions=lambda **kwargs: None
        )
        assert res is True

        # pass and continue
        res = _callable_wrapper(
            task_instance=task_instance_mock,
            python_callable=lambda **kwargs: (Result.PASS, Action.CONTINUE),
            check_end_conditions=lambda **kwargs: None,
        )
        assert res is False

        # pass and retrigger (keep testing)
        res = _callable_wrapper(
            task_instance=task_instance_mock,
            python_callable=lambda **kwargs: (Result.PASS, Action.RETRIGGER),
            check_end_conditions=lambda **kwargs: None,
        )
        assert res is True

        # pass and stop
        res = _callable_wrapper(
            task_instance=task_instance_mock, python_callable=lambda **kwargs: (Result.PASS, Action.STOP), check_end_conditions=lambda **kwargs: None
        )
        assert res is True

        # end conditions met
        res = _callable_wrapper(
            task_instance=task_instance_mock,
            python_callable=lambda **kwargs: (None, Action.CONTINUE),
            check_end_conditions=lambda **kwargs: (None, Action.STOP),
        )
        assert res is True

    def test_callable_exception_overwrites_previous_health_result(self):
        values = {}
        task_instance = MagicMock()
        task_instance.xcom_push.side_effect = lambda key, value: values.update({key: value})
        task_instance.xcom_pull.side_effect = lambda key, task_ids: values.get(key)
        check_end_conditions = lambda **kwargs: None
        assert not _callable_wrapper(
            task_instance=task_instance,
            python_callable=lambda **kwargs: (Result.PASS, Action.CONTINUE),
            check_end_conditions=check_end_conditions,
        )

        def failed_check(**kwargs):
            raise RuntimeError("Cannot check workload")

        with pytest.raises(RuntimeError, match="Cannot check workload"):
            _callable_wrapper(
                task_instance=task_instance,
                python_callable=failed_check,
                check_end_conditions=check_end_conditions,
            )
        assert values["return_value"] == (Result.FAIL, Action.RETRIGGER)
        branch_choices = {
            (Result.PASS, Action.RETRIGGER): "retrigger-pass",
            (Result.PASS, Action.STOP): "stop-pass",
            (Result.FAIL, Action.RETRIGGER): "retrigger-fail",
            (Result.FAIL, Action.STOP): "stop-fail",
        }
        assert (
            _choose_branch(
                task_instance=task_instance,
                branch_choices=branch_choices,
                task_id="test_task",
                check_end_conditions=lambda **kwargs: (None, Action.STOP),
            )
            == "stop-fail"
        )


class TestFailureBudget:
    @staticmethod
    def _decide(sensor, conf, result=Result.FAIL, params=None):
        """Run the decide step for one DAG run and return (branch, pushed xcoms, conf rendered for the next run)."""
        task_instance = MagicMock()
        values: dict[str, Any] = {"return_value": (result, Action.RETRIGGER)}
        task_instance.xcom_push.side_effect = lambda key, value: values.update({key: value})
        task_instance.xcom_pull.side_effect = lambda key, task_ids: values.get(key)
        dag_run = SimpleNamespace(conf=conf, start_date=datetime.now(tz=UTC), data_interval_end=datetime.now(tz=UTC))
        context = {"task_instance": task_instance, "ti": task_instance, "dag_run": dag_run, "params": params or {}}
        branch = sensor.decide_task.python_callable(**context)
        trigger = sensor.retrigger_pass if branch == sensor.retrigger_pass.task_id else sensor.retrigger_fail
        environment = SandboxedEnvironment()
        environment.filters["tojson"] = json.dumps
        render_context = {"dag_run": dag_run, "ti": SimpleNamespace(xcom_pull=lambda task_ids=None, key=None: values.get(key))}
        following = {key: environment.from_string(value).render(render_context) for key, value in trigger.conf.items()}
        return branch, values, following

    @staticmethod
    def _sensor(operator, task_id="budget", **kwargs):
        return HighAvailabilityOperator(task_id=task_id, dag=operator.dag, python_callable=lambda **_: (Result.FAIL, Action.RETRIGGER), **kwargs)

    def test_chain_stops_when_failures_reach_the_limit(self, operator):
        sensor = self._sensor(operator, maxfailures=3, failurewindow=3600)
        branch, _, conf = self._decide(sensor, {})
        assert branch == sensor.retrigger_fail.task_id
        assert len(json.loads(conf["budget-failures"])) == 1
        branch, _, conf = self._decide(sensor, conf)
        assert branch == sensor.retrigger_fail.task_id
        branch, values, _ = self._decide(sensor, conf)
        assert branch == sensor.stop_fail.task_id
        assert len(values["budget-failures"]) == 3

    def test_failures_older_than_the_window_are_dropped(self, operator):
        sensor = self._sensor(operator, maxfailures=2, failurewindow=timedelta(minutes=10))
        stale = (datetime.now(tz=UTC) - timedelta(minutes=11)).isoformat()
        branch, values, _ = self._decide(sensor, {"budget-failures": json.dumps([stale, stale])})
        assert branch == sensor.retrigger_fail.task_id
        assert len(values["budget-failures"]) == 1

    def test_healthy_retriggers_carry_failures_forward(self, operator):
        sensor = self._sensor(operator, maxfailures=2)
        _, _, conf = self._decide(sensor, {})
        branch, _, conf = self._decide(sensor, conf, result=Result.PASS)
        assert branch == sensor.retrigger_pass.task_id
        assert len(json.loads(conf["budget-failures"])) == 1
        assert self._decide(sensor, conf)[0] == sensor.stop_fail.task_id

    def test_force_run_ignores_the_limit(self, operator):
        sensor = self._sensor(operator, maxfailures=1)
        assert self._decide(sensor, {})[0] == sensor.stop_fail.task_id
        assert self._decide(sensor, {}, params={"budget-force-run": True})[0] == sensor.retrigger_fail.task_id

    def test_failures_during_downtime_are_not_counted_and_suppress_alerts(self, operator):
        from airflow_pydantic import Downtime

        always = Downtime(cron="* * * * *", duration=timedelta(hours=1))
        sensor = self._sensor(operator, maxfailures=1, downtime=[always])
        branch, values, conf = self._decide(sensor, {})
        assert branch == sensor.retrigger_fail.task_id
        assert values["budget-failures"] == []
        assert values[SUPPRESS_ALERT_XCOM_KEY]["reason"] == "downtime"
        assert json.loads(conf["budget-failures"]) == []
        assert SUPPRESS_ALERT_XCOM_KEY not in self._decide(sensor, {}, result=Result.PASS)[1]

    def test_downtime_without_a_limit_only_suppresses(self, operator):
        from airflow_pydantic import Downtime

        never = Downtime(cron="0 0 1 1 *", duration=timedelta(minutes=1))
        always = Downtime(cron="* * * * *", duration=timedelta(hours=1))
        sensor = self._sensor(operator, task_id="quiet", downtime=[never, always])
        branch, values, conf = self._decide(sensor, {})
        assert branch == sensor.retrigger_fail.task_id
        assert SUPPRESS_ALERT_XCOM_KEY in values
        assert "quiet-failures" not in conf
        assert SUPPRESS_ALERT_XCOM_KEY not in self._decide(self._sensor(operator, task_id="loud", downtime=[never]), {})[1]

    def test_json_string_conf_carries_failures(self, operator):
        sensor = self._sensor(operator, maxfailures=2, fail_trigger_kwargs={"conf": '{"extra": 1}'})
        task_instance = SimpleNamespace(xcom_pull=lambda task_ids=None, key=None: ["2026-12-12T00:00:00+00:00"])
        context = {"dag_run": SimpleNamespace(conf={}, start_date=datetime(2026, 12, 12, tzinfo=UTC)), "ti": task_instance}
        environment = SandboxedEnvironment()
        environment.filters["tojson"] = json.dumps
        rendered = json.loads(environment.from_string(sensor.retrigger_fail.conf).render(context))
        assert rendered["extra"] == 1
        assert rendered["budget-failures"] == ["2026-12-12T00:00:00+00:00"]
