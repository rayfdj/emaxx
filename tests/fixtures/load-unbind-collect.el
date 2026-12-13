;; lread.c:Fload's bindings, left by the signal of a form of the file:
;; lexical-binding and lread--unescaped-character-literals around a
;; source file (which load-source-file-function reads); those and
;; load-file-name, load-true-file-name, inhibit-file-name-operation and
;; load-in-progress around a compiled file and around a native one.  Then
;; the same bindings left by the signal of a later binding's watcher.
(require 'comp)
(unbind-watch 'lexical-binding 'lread--unescaped-character-literals
              'load-file-name 'load-in-progress)
(defvar unbind-dir (make-temp-file "unbind" t))
(defvar unbind-source (expand-file-name "source.el" unbind-dir))
(defvar unbind-compiled (expand-file-name "compiled.elc" unbind-dir))
(defvar unbind-native (expand-file-name "native.eln" unbind-dir))
(dolist (name '("source" "compiled" "native"))
  (with-temp-file (expand-file-name (concat name ".el") unbind-dir)
    (insert ";;; -*- lexical-binding: t; -*-\n"
            (format "(unbind-fail %S)\n" name))))
(let ((inhibit-message t))
  (byte-compile-file (expand-file-name "compiled.el" unbind-dir))
  (let ((comp-no-spawn nil) (comp-running-batch-compilation t))
    (native-compile (expand-file-name "native.el" unbind-dir) unbind-native)))
(unbind-report
 (unwind-protect
     (list
      (unbind-case lexical-binding
        (load unbind-source nil t))
      (unbind-case lread--unescaped-character-literals
        (load unbind-source nil t))
      (unbind-case lexical-binding
        (load unbind-compiled nil t))
      (unbind-case load-file-name
        (load unbind-compiled nil t))
      (unbind-case load-in-progress
        (load unbind-compiled nil t))
      (unbind-case load-file-name
        (setq unbind-fail-on 'load-in-progress)
        (load unbind-compiled nil t))
      (unbind-case load-file-name
        (load unbind-native nil t))
      (unbind-case load-in-progress
        (load unbind-native nil t))
      (unbind-case load-file-name
        (setq unbind-fail-on 'load-in-progress)
        (load unbind-native nil t)))
   (delete-directory unbind-dir t)))
