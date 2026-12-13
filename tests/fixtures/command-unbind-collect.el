;; callint.c:Fcall_interactively's bindings of current-minibuffer-command
;; (around a command with a Lisp spec, and while a string spec's argument
;; is read), enable-recursive-minibuffers, cursor-in-echo-area (a `k'
;; spec) and command-debug-status (a string spec's command);
;; keyboard.c:read_key_sequence_vs's of the input method's two variables
;; (a key translation's function signals), read_char's of
;; input-method-use-echo-area around input-method-function,
;; timer_check_2's of inhibit-quit around a timer that throws,
;; recursive_edit_1's (a string thrown to `exit' is an error; a throw
;; from pre-command-hook passes) and safe_run_hooks' of inhibit-quit,
;; cmd_error's of standard-output and standard-input around
;; command-error-function, which signals, and its first left by the
;; signal of the second's watcher;
;; minibuf.c's of completion-ignore-case in Fread_buffer and of
;; minibuffer-default in read_minibuf, coding.c:Fread_coding_system's;
;; eval.c:call_debugger's, left by the debugger's signal, by its throw and
;; by the signal of a later binding's watcher.  The minibuffer reads fail
;; at the end of the standard input.  Last, internal--track-mouse, whose
;; function signals: keyboard.c:Finternal_track_mouse binds nothing, and
;; Emaxx's binds track-mouse, so only what the handler gets is printed,
;; not whether the watcher ran.
(unbind-watch 'current-minibuffer-command 'enable-recursive-minibuffers
              'cursor-in-echo-area 'command-debug-status
              'input-method-exit-on-first-char 'input-method-use-echo-area
              'inhibit-quit 'inhibit-redisplay 'completion-ignore-case
              'minibuffer-default 'debugger-may-continue 'inhibit-debugger
              'standard-output 'standard-input 'track-mouse)
(defun unbind-recursive-command (s) (interactive "s") s)
(put 'unbind-recursive-command 'enable-recursive-minibuffers t)
(define-key key-translation-map "a" (lambda (_prompt) (unbind-fail "translation")))
;; eval.c:maybe_call_debugger enters the debugger again only after an
;; input event (when_entered_debugger < num_nonmacro_input_events): one
;; is read first.
(defmacro unbind-debugging (debugger &rest body)
  (declare (indent 1))
  `(let ((debug-on-error t) (debug-on-signal t) (debugger ,debugger))
     (let ((unread-command-events (list (cons t ?c)))) (read-event))
     ,@body))
(unbind-report
 (list
  (unbind-case current-minibuffer-command
    (call-interactively (lambda () (interactive) (unbind-fail "command"))))
  (unbind-case current-minibuffer-command
    (call-interactively (lambda (s) (interactive "s") s)))
  (unbind-case enable-recursive-minibuffers
    (call-interactively 'unbind-recursive-command))
  (unbind-case cursor-in-echo-area
    (let ((unread-command-events (list ?a)))
      (call-interactively (lambda (k) (interactive "k") k))))
  (unbind-case command-debug-status
    (call-interactively (lambda (_n) (interactive "p") (unbind-fail "string-spec"))))
  (unbind-case input-method-exit-on-first-char
    (let ((unread-command-events (list ?a)))
      (read-key-sequence "")))
  (unbind-case input-method-use-echo-area
    (let ((unread-command-events (list ?a)))
      (read-key-sequence-vector "")))
  (unbind-case input-method-use-echo-area
    (let ((unread-command-events (list (cons t ?b)))
          (input-method-function (lambda (_c) (unbind-fail "input-method"))))
      (read-event nil t)))
  (unbind-case inhibit-quit
    (run-with-timer 0 nil (lambda () (unbind-throw "timer")))
    (sit-for 1))
  (unbind-case inhibit-redisplay
    (let ((unread-command-events (list ?b))
          (pre-command-hook (list (lambda () (throw 'exit (make-string 3 ?e))))))
      (recursive-edit)))
  (unbind-case inhibit-redisplay
    (let ((unread-command-events (list ?b))
          (pre-command-hook (list (lambda () (unbind-throw "recursive-edit")))))
      (recursive-edit)))
  (unbind-case inhibit-quit
    (let ((unread-command-events (list ?b))
          (pre-command-hook (list (lambda () (unbind-throw "pre-command")))))
      (recursive-edit)))
  (unbind-case inhibit-quit
    (let ((auto-save-hook (list (lambda () (unbind-throw "auto-save")))))
      (do-auto-save t)))
  (unbind-case completion-ignore-case
    (let ((read-buffer-function (lambda (&rest _) (unbind-fail "read-buffer"))))
      (read-buffer "")))
  (unbind-case completion-ignore-case
    (read-coding-system ""))
  (unbind-case minibuffer-default
    (read-string ""))
  (unbind-case debugger-may-continue
    (unbind-debugging (lambda (&rest _) (unbind-fail "debugger"))
      (car 1)))
  (unbind-case debugger-may-continue
    (unbind-debugging (lambda (&rest _) (unbind-throw "debugger-throw"))
      (car 1)))
  (unbind-case debugger-may-continue
    (unbind-debugging #'ignore
      (setq unbind-fail-on 'inhibit-debugger)
      (car 1)))
  (unbind-case standard-input
    (let ((unread-command-events (list ?\C-p))
          (command-error-function
           (lambda (&rest _) (unbind-fail "command-error"))))
      (with-temp-buffer (recursive-edit))))
  (unbind-case standard-output
    (let ((unread-command-events (list ?\C-p))
          (command-error-function
           (lambda (&rest _) (unbind-fail "command-error-output"))))
      (with-temp-buffer (recursive-edit))))
  (unbind-case standard-output
    (let ((unread-command-events (list ?\C-p))
          (pre-command-hook
           (list (lambda () (setq unbind-fail-on 'standard-input)))))
      (with-temp-buffer (recursive-edit))))
  (car (unbind-case track-mouse
         (internal--track-mouse (lambda () (unbind-fail "track-mouse")))))))
