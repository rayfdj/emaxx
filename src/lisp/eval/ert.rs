use super::*;
use crate::lisp::types::Kind;
#[cfg(test)]
use crate::lisp::types::LispErrorKind;

#[cfg(test)]
fn unquote(value: &Value) -> Value {
    match value.kind() {
        Kind::Cons(_) => {
            if let Ok(items) = value.to_vec()
                && items.len() == 2
                && matches!(items.first().map(|v| v.kind()), Some(Kind::Symbol(name)) if name.is(cached_symbol!("quote")))
            {
                return items[1];
            }
            *value
        }
        _ => *value,
    }
}

impl Interpreter {
    // ── ERT support ──

    /// The tests ert.el knows, as `(ert-select-tests t t)' lists them: each
    /// symbol of the standard obarray whose `ert--test' property is an
    /// `ert-test' record, in the order of their names (apropos-internal's).
    /// ert.el's own registry, read when asked: nothing is copied out.
    pub(crate) fn ert_test_definitions(&self) -> Vec<ErtTestDefinition> {
        let ert_test = Value::symbol("ert-test");
        let property = SymbolName::intern_str("ert--test");
        let mut tests = Vec::new();
        for symbol in self.standard_obarray_symbols().iter() {
            let Some(test) = self.get_symbol_property_of(symbol, &property) else {
                continue;
            };
            let Kind::LispRecord(record) = test.kind() else {
                continue;
            };
            if record.type_tag() != ert_test {
                continue;
            }
            // The type occupies slot zero of the record: name,
            // documentation, body, most-recent-result, expected-result-type,
            // tags and file-name follow.
            let expected_result = record
                .get(5)
                .and_then(|value| value.as_symbol_object().ok())
                .map_or_else(|| ":passed".to_string(), |symbol| symbol.name_text());
            let tags = record
                .get(6)
                .and_then(|value| value.to_vec().ok())
                .unwrap_or_default()
                .into_iter()
                .filter_map(|tag| tag.as_symbol_object().ok())
                .map(|tag| tag.name_text())
                .collect::<Vec<_>>();
            tests.push(ErtTestDefinition {
                name: symbol.name_text(),
                #[cfg(test)]
                body: record.get(3).unwrap_or(Value::Nil),
                #[cfg(test)]
                source_file: record
                    .get(7)
                    .and_then(|value| primitives::string_like(&value).map(|text| text.text)),
                tags,
                expected_result,
            });
        }
        tests.sort_by(|left, right| left.name.cmp(&right.name));
        tests
    }

    #[cfg(test)]
    fn set_ert_test_most_recent_result(&mut self, test: &Value, result: Value) {
        let Kind::LispRecord(record) = test.kind() else {
            return;
        };
        debug_assert_eq!(record.type_tag(), Value::symbol("ert-test"));
        debug_assert!(record.len() > 4);
        if record.type_tag() == Value::symbol("ert-test") {
            record.set(4, result);
        }
    }

    #[cfg(test)]
    fn make_ert_test_result(
        &mut self,
        type_name: &str,
        error: Option<&LispError>,
        duration: std::time::Duration,
    ) -> Value {
        // These are the inherited ert-test-result slots: messages,
        // should-forms, and duration.  Condition-bearing subclasses append
        // condition, backtrace, and infos in that order.
        let mut slots = vec![Value::Nil, Value::Nil, Value::float(duration.as_secs_f64())];
        if let Some(error) = error {
            slots.extend([error_condition_value(error), Value::Nil, Value::Nil]);
        }
        self.create_record(type_name, slots)
    }

    pub fn discovered_tests(&self) -> Vec<DiscoveredTest> {
        self.ert_test_definitions()
            .iter()
            .map(ErtTestDefinition::discovered)
            .collect()
    }

    /// Run all collected ERT tests. Returns (passed, failed, total).
    #[cfg(test)]
    pub fn run_ert_tests(&mut self) -> (usize, usize, usize) {
        let summary = self.run_ert_tests_with_selector(None);
        (summary.passed, summary.failed, summary.total)
    }

    #[cfg(test)]
    pub fn run_ert_tests_with_selector(&mut self, selector: Option<&Value>) -> BatchSummary {
        // GNU's selector `t' enumerates tests through `apropos-internal',
        // which yields symbols in alphabetical order.
        let tests: Vec<ErtTestDefinition> = self
            .ert_test_definitions()
            .into_iter()
            .filter(|test| selector.is_none_or(|selector| selector_matches(selector, test)))
            .collect();
        // The bodies stay reachable while they run, though a test may
        // remove its own `ert--test' property.
        let _bodies = crate::lisp::alloc::RootedVec::<Value>::from_iterator(
            tests.iter().map(|test| test.body),
        );
        let mut summary = BatchSummary::default();
        self.test_results.clear();
        self.last_selected_tests = tests.iter().map(|test| test.name.clone()).collect();
        summary.total = tests.len();

        // GNU keeps the selector and per-run state dynamically visible while
        // each test runs.  Some upstream suites use that public ERT context to
        // decide whether optional expensive subcases were selected.
        let mut stats_env = crate::lisp::types::Env::new();
        let stats_tests = Value::list(
            tests
                .iter()
                .map(|test| {
                    self.get_symbol_property(&test.name, "ert--test")
                        .unwrap_or(Value::Nil)
                })
                .collect::<Vec<_>>(),
        );
        let stats_selector = selector.map(unquote).unwrap_or(Value::T);
        let run_stats = self
            .lookup_function("ert--make-stats", &stats_env)
            .and_then(|function| {
                self.call_function_value(
                    function,
                    Some("ert--make-stats"),
                    &[stats_tests, stats_selector],
                    &mut stats_env,
                )
            })
            .unwrap_or(Value::Nil);

        for test in &tests {
            let mut env: Env = crate::lisp::types::Env::new();
            // SIGCHLD's handle_child_signal records a child's end whenever
            // it comes, between ERT tests too: a completed child left by
            // one test is not `run' throughout every later test.  No
            // output is read and no filter runs outside a wait.
            self.record_child_signals();
            if std::env::var("EMAXX_DEBUG_ERT").is_ok() {
                crate::errprintln!("ERT running: {}", test.name);
            }
            let previous =
                std::mem::replace(&mut self.ert_test_source_file, test.source_file.clone());
            let previous_name = self.current_ert_test_name.replace(test.name.clone());
            let stats_restore =
                self.bind_special_variable("ert--current-run-stats", run_stats, &mut env);
            // GNU pushes the executing test onto `ert--running-tests';
            // helpers like `ert-running-test' read it.
            let test_struct = self
                .get_symbol_property(&test.name, "ert--test")
                .unwrap_or(Value::Nil);
            self.set_ert_test_most_recent_result(&test_struct, Value::Nil);
            let previous_running = self
                .symbol_value("ert--running-tests")
                .unwrap_or(Value::Nil);
            self.set_symbol_value_cell("ert--running-tests", Value::list([test_struct]));
            // GNU's ert--run-test-internal gives each test its own temp
            // buffer ("For now, each test gets its own temp buffer ...
            // just to be safe"); erc's helpers rely on starting in one.
            let saved_buffer_id = self.current_buffer_id();
            let temp_buffer_result = self
                .call_function_value(
                    Value::Symbol("generate-new-buffer".into()),
                    Some("generate-new-buffer"),
                    &[Value::String(SharedText::from_host_str(" *temp*"))],
                    &mut env,
                )
                .and_then(|buffer| self.resolve_buffer_id(&buffer));
            let temp_buffer_id = temp_buffer_result.as_ref().ok().copied();
            if let Some(id) = temp_buffer_id {
                let _ = self.set_current_buffer_id(id);
            }
            // GNU runs every test inside `save-window-excursion', nested in
            // the per-test `with-temp-buffer'.  Keep window creation,
            // selection, and display-buffer side effects test-local too.
            let window_configuration = self.current_window_configuration();
            // GNU `ert--run-test-internal' explicitly binds
            // `lexical-binding' to t inside the per-test temp buffer before
            // invoking the test body.  This is an ERT runner contract, not a
            // property to impose on every lexical closure invocation.
            let lexical_restore =
                self.bind_special_key(cached_symbol!("lexical-binding"), Value::T, &mut env);
            // GNU's `ert--run-test-internal' evaluates the body inside
            // `(catch 'ert--pass ...)'.  Register the catch while the body is
            // running so Lisp `ert-pass' reaches this runner boundary instead
            // of being rejected early as an unhandled `no-catch'.
            let catcher = self.push_active_catch_tag(Value::Symbol("ert--pass".into()));
            let test_started = std::time::Instant::now();
            let mut result = match (
                stats_restore.as_ref(),
                lexical_restore.as_ref(),
                temp_buffer_result.as_ref(),
            ) {
                (Ok(_), Ok(_), Ok(_)) => self.call_function_value(test.body, None, &[], &mut env),
                (Err(error), _, _) | (_, Err(error), _) | (_, _, Err(error)) => Err(error.clone()),
            };
            self.pop_handler_bindings(catcher);
            // GNU's native `kill-emacs` exits immediately: ERT never turns it
            // into a failed test and never runs its ordinary per-test unwind
            // cleanup.  The process-owning batch boundary consumes the
            // pending request after this runner returns.
            if matches!(
                result.as_ref().map_err(LispError::kind),
                Err(LispErrorKind::Terminate(_))
            ) {
                return summary;
            }
            if let Ok(restore) = lexical_restore
                && let Err(error) = self.restore_special_binding(restore, &mut env)
                && result.is_ok()
            {
                result = Err(error);
            }
            if let Err(error) = self.restore_window_configuration(window_configuration)
                && result.is_ok()
            {
                result = Err(error);
            }
            if self.has_buffer_id(saved_buffer_id) {
                let _ = self.set_current_buffer_id(saved_buffer_id);
            }
            if let Some(id) = temp_buffer_id
                && self.has_buffer_id(id)
            {
                let _ = primitives::call(
                    self,
                    "kill-buffer",
                    &[self.buffer_value(id).expect("live buffer object")],
                    &mut env,
                );
            }
            if let Ok(restore) = stats_restore
                && let Err(error) = self.restore_special_binding(restore, &mut env)
                && result.is_ok()
            {
                result = Err(error);
            }
            self.set_symbol_value_cell("ert--running-tests", previous_running);
            self.ert_test_source_file = previous;
            self.current_ert_test_name = previous_name;
            // GNU wraps each test body in (catch 'ert--pass ...); `ert-pass'
            // terminates the test successfully by throwing to that tag.
            if let Err(LispErrorKind::Throw(tag, _)) = result.as_ref().map_err(LispError::kind)
                && matches!(tag.kind(), Kind::Symbol(tag) if SymbolName::find_initial("ert--pass") == Some(tag))
            {
                result = Ok(Value::Nil);
            }
            match result {
                Ok(_) => {
                    summary.passed += 1;
                    if test.expected_result == ":failed" {
                        summary.unexpected += 1;
                    }
                    self.test_results.push(TestOutcome {
                        duration_ns: None,
                        infos: Vec::new(),
                        expected: Some(test.expected_result != ":failed"),
                        name: test.name.clone(),
                        status: TestStatus::Passed,
                        condition_type: None,
                        message: None,
                    });
                    let result =
                        self.make_ert_test_result("ert-test-passed", None, test_started.elapsed());
                    self.set_ert_test_most_recent_result(&test_struct, result);
                }
                Err(e) => {
                    // `ert-skip' signals ert-test-skipped directly.
                    let status = match e.kind() {
                        LispErrorKind::SignalValue(condition)
                            if matches!(condition.car().map(|v| v.kind()), Ok(Kind::Symbol(kind))
                                if SymbolName::find_initial("ert-test-skipped") == Some(kind)) =>
                        {
                            TestStatus::Skipped
                        }
                        _ => TestStatus::Failed,
                    };
                    let expected_failure = test.expected_result == ":failed";
                    match status {
                        TestStatus::Passed => summary.passed += 1,
                        TestStatus::Failed => {
                            summary.failed += 1;
                            if !expected_failure {
                                summary.unexpected += 1;
                            }
                        }
                        TestStatus::Skipped => summary.skipped += 1,
                    }
                    let result_type = match &status {
                        TestStatus::Skipped => "ert-test-skipped",
                        TestStatus::Failed => "ert-test-failed",
                        TestStatus::Passed => unreachable!("errors cannot produce passed results"),
                    };
                    self.test_results.push(TestOutcome {
                        duration_ns: None,
                        infos: Vec::new(),
                        expected: Some(status == TestStatus::Skipped || expected_failure),
                        name: test.name.clone(),
                        status,
                        condition_type: Some(e.condition_type()),
                        message: Some(e.to_string()),
                    });
                    let result =
                        self.make_ert_test_result(result_type, Some(&e), test_started.elapsed());
                    self.set_ert_test_most_recent_result(&test_struct, result);
                }
            }
            // The ends of the children this test made, as SIGCHLD's
            // handler would have recorded them.
            self.record_child_signals();
        }
        summary
    }
}

#[cfg(test)]
fn selector_atom(value: &Value) -> String {
    match unquote(value).kind() {
        Kind::Symbol(name) => name.name_text(),
        Kind::StringObject(value) => value.borrow().text(),
        other => other.to_string(),
    }
}

#[cfg(test)]
fn selector_matches(selector: &Value, test: &ErtTestDefinition) -> bool {
    match crate::lisp::types::eq_dispatch(unquote(selector)).kind() {
        Kind::Nil => false,
        Kind::T => true,
        Kind::Symbol(name) if name.name_bytes_eq(b"t") => true,
        Kind::Symbol(name) if name.name_bytes_eq(b"nil") => false,
        Kind::Symbol(name) => name.name_bytes_eq(test.name.as_bytes()),
        Kind::StringObject(pattern) => Regex::new(&pattern.borrow().text())
            .map(|regex| regex.is_match(&test.name))
            .unwrap_or(false),
        Kind::Cons(_) => {
            let Ok(items) = unquote(selector).to_vec() else {
                return false;
            };
            if items.is_empty() {
                return false;
            }
            match symbol_name(&items[0]).as_deref() {
                Some("tag") => items
                    .get(1)
                    .map(|tag| {
                        test.tags
                            .iter()
                            .any(|candidate| candidate == &selector_atom(tag))
                    })
                    .unwrap_or(false),
                Some("not") => items
                    .get(1)
                    .is_some_and(|inner| !selector_matches(inner, test)),
                Some("or") => items[1..].iter().any(|inner| selector_matches(inner, test)),
                Some("and") => items[1..].iter().all(|inner| selector_matches(inner, test)),
                Some("member") => items[1..]
                    .iter()
                    .any(|item| selector_atom(item) == test.name),
                Some("eql") => items
                    .get(1)
                    .is_some_and(|item| selector_atom(item) == test.name),
                _ => false,
            }
        }
        _ => false,
    }
}
