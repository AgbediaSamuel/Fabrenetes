package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"strconv"
	"strings"
	"text/tabwriter"
	"time"

	"fabrenetes/internal/api"
)

func createService(ctx context.Context, args []string) error {
	flags := flag.NewFlagSet("create", flag.ContinueOnError)
	name := flags.String("name", "", "service name (required)")
	replicas := flags.Int("replicas", 1, "number of instances to run")
	port := flags.Int("port", 0, "application port; each worker picks an available port at or above it")
	image := flags.String("image", "", "file containing a prebuilt container image")
	var packagePaths []string
	flags.Func("package", "application file or directory to upload (repeat for multiple files)", func(path string) error {
		if path == "" {
			return errors.New("package path is required")
		}
		packagePaths = append(packagePaths, path)
		return nil
	})
	stateful := flags.Bool("stateful", false, "give the service a replicated dictionary on three workers")
	partitioning := flags.String("partitioning", "none", "dictionary layout: none or hash (stateful services only)")
	partitions := flags.Int("partitions", 1, "fixed number of dictionary partitions (stateful services only)")
	address := coordinatorFlag(flags)
	flags.Usage = func() {
		fmt.Fprintln(os.Stderr, "Usage: fabrenetes create [flags] executable [args...]")
		fmt.Fprintln(os.Stderr, "       fabrenetes create [flags] --image file [executable [args...]]")
		flags.PrintDefaults()
	}
	err := flags.Parse(args)
	if err != nil {
		return err
	}
	if *stateful {
		replicasSet := false
		flags.Visit(func(f *flag.Flag) {
			if f.Name == "replicas" {
				replicasSet = true
			}
		})
		if !replicasSet {
			*replicas = 3
		}
		if *replicas != 3 {
			return errors.New("stateful services require three replicas")
		}
		if *partitions < 1 || (*partitioning != "none" && *partitioning != "hash") || (*partitioning == "none" && *partitions != 1) {
			return errors.New("choose partitioning none with one partition, or hash with a positive partition count")
		}
	} else {
		partitionFlags := false
		flags.Visit(func(f *flag.Flag) {
			if f.Name == "partitioning" || f.Name == "partitions" {
				partitionFlags = true
			}
		})
		if partitionFlags {
			return errors.New("partitioning and partitions require --stateful")
		}
	}
	if !api.ValidName(*name) || *replicas < 1 {
		return errors.New("create requires a valid name and a positive replica count")
	}
	if *image != "" && len(packagePaths) > 0 {
		return errors.New("choose either --image or --package")
	}
	if *image == "" && flags.NArg() == 0 {
		return errors.New("a process service requires an executable")
	}
	if *port < 0 || *port > 65535 {
		return errors.New("port must be between 1 and 65535 when supplied")
	}

	spec := api.ServiceSpec{
		Name:     *name,
		Replicas: *replicas,
		Port:     *port,
		Stateful: *stateful,
	}
	if flags.NArg() > 0 {
		if strings.TrimSpace(flags.Arg(0)) == "" {
			return errors.New("executable cannot be blank")
		}
		spec.Command = flags.Arg(0)
		spec.Args = flags.Args()[1:]
	}
	if *stateful {
		spec.Partitioning = *partitioning
		spec.Partitions = *partitions
	}
	if *image != "" {
		info, err := os.Lstat(*image)
		if err != nil {
			return err
		}
		if !info.Mode().IsRegular() {
			return errors.New("--image requires a single image archive file")
		}
		spec.Image, err = uploadPackage(ctx, *address, []string{*image})
		if err != nil {
			return err
		}
	} else if len(packagePaths) > 0 {
		spec.Package, err = uploadPackage(ctx, *address, packagePaths)
		if err != nil {
			return err
		}
	}
	var service api.Service
	err = coordinatorRequest(ctx, http.MethodPost, *address, "services", spec, &service)
	if err != nil {
		return err
	}
	fmt.Printf("Created %s with %d replicas\n", service.Name, service.Replicas)
	if service.Endpoint != "" {
		fmt.Println("Address:", strings.TrimRight(*address, "/")+service.Endpoint)
	}
	return nil
}

func listServices(ctx context.Context, args []string) error {
	flags := flag.NewFlagSet("services", flag.ContinueOnError)
	address := coordinatorFlag(flags)
	err := flags.Parse(args)
	if err != nil {
		return err
	}
	if flags.NArg() != 0 {
		return errors.New("services takes flags only")
	}
	var result api.ServicesResponse
	err = coordinatorRequest(ctx, http.MethodGet, *address, "services", nil, &result)
	if err != nil {
		return err
	}
	writer := tabwriter.NewWriter(os.Stdout, 0, 4, 2, ' ', 0)
	fmt.Fprintln(writer, "SERVICE\tTYPE\tWORKER\tPORT\tPID\tSTATUS\tRESTARTS\tADDRESS\tERROR")
	for _, service := range result.Services {
		kind := "process"
		if service.Image != "" {
			kind = "container"
		}
		for _, instance := range service.Instances {
			port := "-"
			if instance.Port > 0 {
				port = strconv.Itoa(instance.Port)
			}
			endpoint := "-"
			if service.Endpoint != "" {
				endpoint = strings.TrimRight(*address, "/") + service.Endpoint
			}
			fmt.Fprintf(writer, "%s\t%s\t%s\t%s\t%d\t%s\t%d\t%s\t%s\n", service.Name, kind, instance.WorkerID, port, instance.PID, instance.Status, instance.Restarts, endpoint, instance.Error)
		}
	}
	return writer.Flush()
}

func deleteService(ctx context.Context, args []string) error {
	flags := flag.NewFlagSet("delete", flag.ContinueOnError)
	address := coordinatorFlag(flags)
	err := flags.Parse(args)
	if err != nil {
		return err
	}
	if flags.NArg() != 1 || !api.ValidName(flags.Arg(0)) {
		return errors.New("delete requires a service name after its flags")
	}
	path := "services/" + url.PathEscape(flags.Arg(0))
	err = coordinatorRequest(ctx, http.MethodDelete, *address, path, nil, nil)
	if err != nil {
		return err
	}
	fmt.Println("Deleted", flags.Arg(0))
	return nil
}

func coordinatorRequest(ctx context.Context, method, address, path string, body, result any) error {
	endpoint, err := url.JoinPath(address, path)
	if err != nil {
		return err
	}
	var buffer bytes.Buffer
	if body != nil {
		err = json.NewEncoder(&buffer).Encode(body)
		if err != nil {
			return err
		}
	}
	request, err := http.NewRequestWithContext(ctx, method, endpoint, &buffer)
	if err != nil {
		return err
	}
	if body != nil {
		request.Header.Set("Content-Type", "application/json")
	}
	client := &http.Client{Timeout: 3 * time.Second}
	defer client.CloseIdleConnections()
	response, err := client.Do(request)
	if err != nil {
		return err
	}
	return readCoordinatorResponse(response, result)
}

func readCoordinatorResponse(response *http.Response, result any) error {
	defer response.Body.Close()
	data, err := io.ReadAll(response.Body)
	if err != nil {
		return err
	}
	if response.StatusCode >= 300 {
		var failure api.ErrorResponse
		err = json.Unmarshal(data, &failure)
		if err == nil && failure.Error != "" {
			return errors.New(failure.Error)
		}
		return fmt.Errorf("coordinator returned %s", response.Status)
	}
	if result == nil {
		return nil
	}
	return json.Unmarshal(data, result)
}
