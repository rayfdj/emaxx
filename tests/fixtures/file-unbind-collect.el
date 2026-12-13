;; fileio.c:Finsert_file_contents' bindings of inhibit-point-motion-hooks
;; and inhibit-modification-hooks around after-insert-file-functions, and
;; of buffer-file-name around a REPLACE's deletion; process.c's of
;; last-nonmenu-event around a filter and a sentinel (whose signal passes
;; on under debug-on-error); callproc.c:create_temp_file's of
;; coding-system-for-write and file-name-handler-alist around write_region
;; and call_process's of inhibit-modification-hooks around the decoding,
;; with coding.c's safe_call of a conversion function under
;; inhibit-redisplay (a throw leaves these: the signal is muted); and
;; pdumper.c:Fdump_emacs_portable's of command-line-processed.
(unbind-watch 'inhibit-modification-hooks 'inhibit-point-motion-hooks
              'buffer-file-name 'last-nonmenu-event 'file-name-handler-alist
              'coding-system-for-write 'inhibit-redisplay 'command-line-processed)
(defvar unbind-text (make-temp-file "unbind"))
(with-temp-file unbind-text (insert "abc\n"))
(defun unbind-post-read (_n) (unbind-throw "post-read"))
(defun unbind-pre-write (_from _to) (unbind-throw "pre-write"))
(define-coding-system 'unbind-post-read "Its post-read conversion throws."
  :coding-type 'raw-text :mnemonic ?u
  :post-read-conversion 'unbind-post-read)
(define-coding-system 'unbind-pre-write "Its pre-write conversion throws."
  :coding-type 'raw-text :mnemonic ?u
  :pre-write-conversion 'unbind-pre-write)
(defun unbind-process (&rest keys)
  (let ((process (apply #'make-process :name "unbind" :command '("echo" "hi")
                        :connection-type 'pipe keys))
        (debug-on-error t))
    (unwind-protect
        (while (accept-process-output process 5))
      (delete-process process))))
(unbind-report
 (unwind-protect
     (list
      (unbind-case inhibit-modification-hooks
        (with-temp-buffer
          (let ((after-insert-file-functions
                 (list (lambda (_n) (unbind-fail "after-insert")))))
            (insert-file-contents unbind-text))))
      (unbind-case inhibit-point-motion-hooks
        (with-temp-buffer
          (let ((after-insert-file-functions
                 (list (lambda (_n) (unbind-fail "after-insert-motion")))))
            (insert-file-contents unbind-text))))
      (unbind-case buffer-file-name
        (with-temp-buffer
          (insert "abXYc\n")
          (let ((before-change-functions
                 (list (lambda (_b _e) (unbind-fail "replace")))))
            (insert-file-contents unbind-text nil nil nil t))))
      (unbind-case last-nonmenu-event
        (unbind-process :filter (lambda (_p _s) (unbind-fail "filter"))))
      (unbind-case last-nonmenu-event
        (unbind-process :sentinel (lambda (_p _s) (unbind-fail "sentinel"))))
      (unbind-case file-name-handler-alist
        (let ((coding-system-for-write 'unbind-pre-write))
          (call-process-region "text" nil "cat")))
      (unbind-case coding-system-for-write
        (let ((coding-system-for-write 'unbind-pre-write))
          (call-process-region "text" nil "cat")))
      (unbind-case inhibit-modification-hooks
        (with-temp-buffer
          (let ((coding-system-for-read 'unbind-post-read))
            (call-process "echo" nil t nil "hi"))))
      (unbind-case inhibit-redisplay
        (with-temp-buffer
          (let ((coding-system-for-read 'unbind-post-read))
            (call-process "echo" nil t nil "hi"))))
      (unbind-case command-line-processed
        (dump-emacs-portable "/nonexistent-unbind-directory/dump.pdmp")))
   (delete-file unbind-text)))
