;;; -*- lexical-binding: t; -*-
;; minibuf.c:read_minibuf records run_exit_minibuf_hook after
;; read_minibuf_unwind, so the hook runs first as the read is unwound.
;; keyboard.c:safe_run_hooks mutes a signal of `minibuffer-exit-hook',
;; not a throw: eval.c:unwind_to_catch keeps the thrown value in its
;; catch and goes on undoing read_minibuf's records, of which
;; read_minibuf_unwind calls `minibuffer-inactive-mode', whose hook here
;; collects and conses.  The catch then gets the value whole.  A
;; keyboard macro types into the minibuffer of a command, six times a
;; line: the hook throws after the read has exited, then after a signal
;; of the minibuffer's setup (`forward-char' past the end of the initial
;; input) is already on its way.  (A reviewer's probe of this class.)
(defun unbind-cons (n)
  (let ((acc nil))
    (dotimes (i n) (push (cons i (make-string 2 ?a)) acc))
    (length acc)))
(defun unbind-deep (n)
  (if (> n 0) (1+ (unbind-deep (1- n))) 0))
(defvar unbind-initial nil)
(defvar unbind-ran 0)
(defun unbind-read-string ()
  (interactive)
  (read-string "P: " unbind-initial))
(global-set-key [f5] 'unbind-read-string)
(add-hook 'minibuffer-inactive-mode-hook
          (lambda ()
            (setq unbind-ran (1+ unbind-ran))
            (unbind-deep 40)
            (unbind-cons 1500)
            (garbage-collect)
            (unbind-deep 40)
            (unbind-cons 6000)))
(defun unbind-exit-hook-throw (name initial keys)
  (let ((whole 0) (reclaimed 0) (unbind-initial initial))
    (dotimes (_ 6)
      (setq unbind-ran 0)
      (let ((caught
             (let ((minibuffer-exit-hook
                    (list (lambda ()
                            (throw 'unbind-tag
                                   (list "exit-throw" (make-string 3 ?x)
                                         (list 1 2)))))))
               (condition-case err
                   (catch 'unbind-tag (execute-kbd-macro keys))
                 (error (list 'err err))))))
        (unbind-deep 40)
        (unbind-cons 6000)
        (if (equal caught '("exit-throw" "xxx" (1 2)))
            (setq whole (1+ whole))
          (setq reclaimed (1+ reclaimed)))))
    (princ (format "%s: whole=%d reclaimed=%d hook-ran=%S depth=%d\n"
                   name whole reclaimed (> unbind-ran 0)
                   (minibuffer-depth)))))
(unbind-exit-hook-throw "read" nil [f5 ?a return])
(unbind-exit-hook-throw "setup" '("ab" . 9) [f5])
