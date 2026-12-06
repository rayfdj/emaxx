;;; -*- lexical-binding: t; -*-
;; A thread that yields from inside its own collection, while another
;; thread collects next.  The "collector" thread conses and collects
;; whenever `th-go' is set; the main thread sets it and yields twice
;; from Lisp that Rust runs in the middle of an operation (a watcher of
;; `setq' or of an unbinding, an `unwind-protect' cleanup run while a
;; signal unwinds), then collects.  Every watched variable's watcher
;; yields while `zz-armed' is set, `symbols-with-pos-enabled' among
;; them, which `garbage-collect' binds around its collection: the
;; collector's own collection then yields as it unbinds.  Each case runs
;; three times and prints its result and whether a watcher yielded.
;; E, F and G are the controls: E yields at top level and never arms
;; the watchers, F's collector does not collect, and G's main thread
;; yields inside its own collection (post-gc-hook throws).
(defun zz-cons (n) (let (acc) (dotimes (i n) (push (vector i (make-string 5 ?q) (float i)) acc)) (length acc)))
(defun zz-deep (n) (if (> n 0) (1+ (zz-deep (1- n))) 0))
(defun zz-data (tag) (list tag (make-string 3 ?x) (list 1 2)))
(defvar th-go nil) (defvar th-count 0) (defvar th-stop nil) (defvar th-collect t)
(defvar th (make-thread (lambda () (while (not th-stop)
                                     (when th-go (zz-deep 50) (zz-cons 3000) (when th-collect (garbage-collect)) (zz-cons 3000) (setq th-count (1+ th-count)))
                                     (thread-yield))) "collector"))
(defvar zz-armed nil) (defvar zz-ran 0)
(defvar zz-var 0)
(defun zz-yield () (setq zz-ran (1+ zz-ran)) (setq th-go t) (thread-yield) (thread-yield) (setq th-go nil))
(defun zz-watch (&rest vars)
  (dolist (v vars)
    (add-variable-watcher v (lambda (_s _n op _w) (when (and zz-armed (memq op '(unlet set))) (zz-yield))))))
(zz-watch 'zz-var 'print-escape-nonascii 'lexical-binding 'inhibit-modification-hooks 'symbols-with-pos-enabled)
;; Whether the collector has run by the end of a case depends on the
;; scheduler of GNU's threads, so it is not printed.
(defmacro zz-case (name &rest body)
  `(let (rs)
     (dotimes (_ 3)
       (setq zz-armed nil zz-ran 0)
       (let ((r (condition-case e (catch 'zz-tag (list 'val (progn ,@body))) (error (cons 'err e)))))
         (setq zz-armed nil)
         (zz-deep 50) (zz-cons 3000) (garbage-collect) (zz-cons 3000)
         (push (list r (> zz-ran 0)) rs)))
     (princ (format "%s: %S\n" ,name (if (and (equal (nth 0 rs) (nth 1 rs)) (equal (nth 1 rs) (nth 2 rs))) (car rs) (cons 'VARIES rs))))))
(defun zz-sig (tag) (setq zz-armed t) (signal 'error (zz-data tag)))
(defun zz-thr (tag) (setq zz-armed t) (throw 'zz-tag (zz-data tag)))

(zz-case "E plain yield to collector, no watcher" (setq th-go t) (thread-yield) (thread-yield) (setq th-go nil) (zz-data "plain"))
(setq th-collect nil)
(zz-case "F prin1 buffer, signal, unlet yields, collector does not collect"
  (with-temp-buffer (let ((print-unreadable-function (lambda (_o _e) (zz-sig "print")))) (prin1 (make-marker) (current-buffer)))))
(setq th-collect t)
(zz-case "G gc post-gc-hook throws, unlet yields+collects"
  (let ((post-gc-hook (list (lambda () (setq post-gc-hook nil) (zz-thr "post-gc"))))) (garbage-collect)))
(zz-case "A round-C let, body signals, unlet yields+collects" (eval '(let ((zz-var 1)) (zz-sig "let")) t))
(zz-case "A2 round-C let, value, unlet yields+collects" (setq zz-armed t) (eval '(let ((zz-var 1)) (zz-data "let-val")) t))
(zz-case "B prin1 buffer, unreadable fn signals, unlet yields+collects"
  (with-temp-buffer (let ((print-unreadable-function (lambda (_o _e) (zz-sig "print")))) (prin1 (make-marker) (current-buffer)))))
(defvar zz-el (make-temp-file "zzth" nil ".el" ";;; -*- lexical-binding: t; -*-\n(zz-sig \"load-src\")\n"))
(zz-case "C load source signals, unlet yields+collects" (load zz-el nil t))
(delete-file zz-el)
(zz-case "D setq watcher yields+collects, no exit in flight" (setq zz-armed t) (setq zz-var 5) (zz-data "setq"))
(zz-case "H round-C let, body ok, unwind-protect form yields+collects, then signal"
  (eval '(let ((zz-var 1)) (unwind-protect (zz-sig "uwp") (zz-yield))) t))
(setq th-stop t) (thread-join th) (princ "joined\n")
